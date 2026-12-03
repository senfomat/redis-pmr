"""Reads the current state of dirty keys from the local server."""

import logging
from collections.abc import Callable

from redis.asyncio import Redis
from redis.exceptions import RedisError

from redis_pmr.backoff import ExponentialBackoff
from redis_pmr.buffer import CoalescingBuffer, TargetSet
from redis_pmr.config import ReplicationConfig
from redis_pmr.mutation_io import Mutation, read_mutations


logger = logging.getLogger(__name__)

type FanOut = Callable[[Mutation, TargetSet], None]


class SnapshotFetcher:
    """Turns dirty keys into :class:`Mutation` snapshots and fans them out."""

    def __init__(
        self,
        client: Redis,
        dirty: CoalescingBuffer[str, TargetSet],
        fan_out: FanOut,
        backoff: ExponentialBackoff,
        replication: ReplicationConfig,
    ) -> None:
        """Create a fetcher reading from *client*.

        Args:
            client: Client of the local server.
            dirty: The keys to snapshot.
            fan_out: Receives every mutation with its targets.
            backoff: Delay between failed reads.
            replication: Provides the batch size and the echo marker names.

        """
        self._client = client
        self._dirty = dirty
        self._fan_out = fan_out
        self._backoff = backoff
        self._replication = replication
        self._busy = False
        self.snapshots = 0
        self.echoes = 0

    @property
    def idle(self) -> bool:
        """True if no dirty keys are pending or in flight."""
        return not self._busy and not len(self._dirty)

    async def run(self) -> None:
        """Process dirty keys forever."""
        while True:
            batch = await self._dirty.drain(self._replication.batch_size)
            self._busy = True
            mutations: list[Mutation | None] | None = None

            try:
                mutations = await read_mutations(
                    self._client, [key for key, _ in batch], self._replication
                )
            except (RedisError, OSError) as error:
                logger.warning(
                    "reading %d keys from local server failed: %s", len(batch), error
                )
            finally:
                # Also on cancellation: nothing read must get lost.
                if mutations is None:
                    self._dirty.requeue(batch)

                self._busy = False

            if mutations is None:
                await self._backoff.sleep()
                continue

            self._backoff.reset()
            self.snapshots += len(mutations)

            for (_, targets), mutation in zip(batch, mutations, strict=True):
                if mutation is None:
                    self.echoes += 1
                else:
                    self._fan_out(mutation, targets)
