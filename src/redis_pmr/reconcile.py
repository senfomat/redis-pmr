"""Re-marks all keys matching the patterns as dirty (full resync via SCAN)."""

import asyncio
import logging

from redis.asyncio import Redis
from redis.exceptions import RedisError

from redis_pmr.buffer import CoalescingBuffer, TargetSet, merge_targets
from redis_pmr.config import Settings


logger = logging.getLogger(__name__)


class Reconciler:
    """Serves requests to push the pattern keys again to some or all targets.

    Requests that pile up while a scan runs are merged into one, and a failed
    scan is retried, so callers only ever fire and forget.
    """

    def __init__(
        self,
        settings: Settings,
        data_client: Redis,
        dirty: CoalescingBuffer[str, TargetSet],
    ) -> None:
        """Create a reconciler.

        Args:
            settings: The configuration.
            data_client: Client of the local server, used for SCAN.
            dirty: Receives the scanned keys.

        """
        self._settings = settings
        self._data_client = data_client
        self._dirty = dirty
        self._requests: asyncio.Queue[TargetSet] = asyncio.Queue()
        self.reconciled = 0

    def request(self, targets: TargetSet = None) -> None:
        """Ask for the pattern keys to be pushed again to *targets* (None = all)."""
        self._requests.put_nowait(targets)

    def request_for(self, target: str) -> None:
        """Ask for the pattern keys to be pushed again to one target."""
        self.request(frozenset({target}))

    async def run(self) -> None:
        """Serve reconcile requests until cancelled."""
        while True:
            targets = await self._requests.get()

            while not self._requests.empty():
                targets = merge_targets(targets, self._requests.get_nowait())

            try:
                count = await self.scan(targets)
            except (RedisError, OSError) as error:
                logger.warning("reconcile failed, retrying: %s", error)
                self._requests.put_nowait(targets)
                await asyncio.sleep(self._settings.backoff.maximum)
                continue

            self.reconciled += count
            logger.info(
                "reconcile queued %d keys for %s",
                count,
                "all targets" if targets is None else ", ".join(sorted(targets)),
            )

    async def scan(self, targets: TargetSet) -> int:
        """Mark every key matching the patterns as dirty for *targets*.

        Returns:
            The number of keys marked.

        """
        count = 0

        for pattern in self._settings.replication.patterns:
            async for key in self._data_client.scan_iter(
                match=pattern, count=self._settings.replication.scan_count
            ):
                try:
                    name = key.decode("utf-8")
                except UnicodeDecodeError:
                    # A replacement character would replicate a different key.
                    logger.warning("reconcile skips non-UTF-8 key %r", key)
                    continue

                self._dirty.put(name, targets)
                count += 1

        return count
