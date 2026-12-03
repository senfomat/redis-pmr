"""Wires listener, fetcher and targets together."""

import asyncio
import logging

from redis_pmr.backoff import ExponentialBackoff
from redis_pmr.buffer import CoalescingBuffer, TargetSet, merge_targets
from redis_pmr.clients import create_client
from redis_pmr.config import Settings
from redis_pmr.fetcher import Mutation, SnapshotFetcher
from redis_pmr.identity import LocalIdentity, remote_nodes
from redis_pmr.reconcile import Reconciler
from redis_pmr.source import SourceListener
from redis_pmr.target import TargetReplicator, TargetState


logger = logging.getLogger(__name__)

IDLE_POLL_INTERVAL = 0.05


class Replicator:
    """Replicates keys of the local server to all other configured nodes."""

    def __init__(self, settings: Settings) -> None:
        """Build all components from *settings*."""
        self.settings = settings
        self.identity = LocalIdentity()
        self.dirty: CoalescingBuffer[str, TargetSet] = CoalescingBuffer(
            merge=merge_targets
        )
        self._data_client = create_client(settings.local, settings, retry=True)
        self.reconciler = Reconciler(settings, self._data_client, self.dirty)
        self.source = SourceListener(
            settings, self.dirty, self.identity, self.reconciler.request
        )
        self.targets = [
            TargetReplicator(node, settings, self.identity, self.reconciler.request_for)
            for node in remote_nodes(settings.nodes, settings.node)
        ]
        self.fetcher = SnapshotFetcher(
            self._data_client,
            self.dirty,
            self._fan_out,
            ExponentialBackoff(settings.backoff),
            settings.replication,
        )

    def _fan_out(self, mutation: Mutation, targets: TargetSet) -> None:
        for target in self.targets:
            if targets is None or target.name in targets:
                target.submit(mutation)

    @property
    def idle(self) -> bool:
        """True if no work is pending anywhere."""
        return self.fetcher.idle and all(target.idle for target in self.targets)

    async def wait_idle(self, limit: float) -> bool:
        """Wait up to *limit* seconds until all pending work is applied.

        Returns:
            True if everything was applied, False on timeout.

        """
        try:
            async with asyncio.timeout(limit):
                # Idleness spans several components; polling is simplest and
                # only happens during shutdown.
                while not self.idle:  # ruff: ignore[async-busy-wait]
                    await asyncio.sleep(IDLE_POLL_INTERVAL)
        except TimeoutError:
            return False

        return True

    async def run(self, stop: asyncio.Event) -> None:
        """Replicate until *stop* is set, then drain pending work."""
        if self.settings.node is not None:
            logger.info("running as node '%s'", self.settings.node)

        try:
            async with asyncio.TaskGroup() as group:
                producers = [
                    group.create_task(self.source.run(), name="source"),
                    group.create_task(self.reconciler.run(), name="reconcile"),
                ]
                workers = [
                    group.create_task(self.fetcher.run(), name="fetcher"),
                    *(
                        group.create_task(target.run(), name=f"target:{target.name}")
                        for target in self.targets
                    ),
                ]

                if self.settings.replication.stats_interval > 0:
                    workers.append(group.create_task(self._log_stats(), name="stats"))

                await stop.wait()
                logger.info("shutting down")

                for task in producers:
                    task.cancel()

                timeout = self.settings.replication.shutdown_drain_timeout

                if not await self.wait_idle(timeout):
                    logger.warning(
                        "shutdown: %d dirty keys and %d mutations not replicated",
                        len(self.dirty),
                        sum(target.pending for target in self.targets),
                    )

                for task in workers:
                    task.cancel()
        finally:
            await self._data_client.aclose()

    def stats_line(self) -> str:
        """Summarize the counters of all components.

        Returns:
            A single human-readable log line.

        """
        targets = " ".join(
            f"{target.name}={target.state}/pending:{target.pending}"
            f"/applied:{target.applied}/errors:{target.errors}"
            f"/dropped:{target.dropped}"
            for target in self.targets
        )
        return (
            f"events={self.source.events} reconciled={self.reconciler.reconciled} "
            f"dirty={len(self.dirty)} snapshots={self.fetcher.snapshots} "
            f"echoes={self.fetcher.echoes} {targets}"
        )

    async def _log_stats(self) -> None:
        while True:
            await asyncio.sleep(self.settings.replication.stats_interval)
            logger.info("stats: %s", self.stats_line())


__all__ = ["Replicator", "TargetState"]
