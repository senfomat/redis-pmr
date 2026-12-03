"""Listens for keyspace notifications on the local server."""

import asyncio
import logging
from collections.abc import Callable

from redis.asyncio import Redis
from redis.asyncio.keyspace_notifications import AsyncKeyspaceNotifications
from redis.exceptions import RedisError

from redis_pmr.backoff import ExponentialBackoff
from redis_pmr.buffer import CoalescingBuffer, TargetSet
from redis_pmr.clients import client_db, create_client, redact_url
from redis_pmr.config import Settings
from redis_pmr.events import EventAction, classify
from redis_pmr.identity import LocalIdentity
from redis_pmr.preflight import (
    PreflightError,
    Status,
    ensure_notify_flags,
    fetch_server_info,
    judge_local,
    read_notify_flags,
)


logger = logging.getLogger(__name__)


class SourceListener:
    """Marks keys as dirty when keyspace notifications arrive.

    Pub/Sub is fire-and-forget, so every reconnect means events may have been
    lost. The listener therefore never relies on redis-py's silent reconnect:
    it builds a fresh connection, re-runs the preflight, re-subscribes and
    optionally requests a reconcile of the configured patterns.
    """

    def __init__(
        self,
        settings: Settings,
        dirty: CoalescingBuffer[str, TargetSet],
        identity: LocalIdentity,
        request_reconcile: Callable[[], None],
    ) -> None:
        """Create a listener.

        Args:
            settings: The configuration.
            dirty: Receives the keys to replicate.
            identity: Updated with the local server's info on every connect.
            request_reconcile: Asks for all targets to be resynced.

        """
        self._settings = settings
        self._dirty = dirty
        self._identity = identity
        self._request_reconcile = request_reconcile
        self._backoff = ExponentialBackoff(settings.backoff)
        self._connected_once = False
        self.events = 0

    async def run(self) -> None:
        """Listen until cancelled, reconnecting on failures.

        Raises:
            PreflightError: If the local server fails the preflight before the
                first successful connect (later failures are retried).

        """
        while True:
            client = create_client(self._settings.local, self._settings, retry=False)

            try:
                await self._listen(client)
            except PreflightError as error:
                if not self._connected_once:
                    raise

                # Expected condition (e.g. CONFIG locked), a traceback adds nothing.
                logger.error("local server: %s", error)  # ruff: ignore[error-instead-of-exception]
                await asyncio.sleep(self._settings.backoff.maximum)
            except (RedisError, OSError) as error:
                await self._backoff.retry_after(error, "local server")
            finally:
                await client.aclose()

    async def _listen(self, client: Redis) -> None:
        replication = self._settings.replication
        info = await fetch_server_info(client)
        flags = await read_notify_flags(client)
        verdict = judge_local(
            info,
            flags,
            minimum=replication.min_version,
            manage=self._settings.local.manage_notify_config,
        )

        if not verdict.ok:
            raise PreflightError(verdict.message)

        if verdict.status is Status.FIXABLE:
            flags = await ensure_notify_flags(client, flags)

        db = client_db(client)

        async with AsyncKeyspaceNotifications(client) as notifications:
            for pattern in replication.patterns:
                await notifications.subscribe_keyspace(pattern, db=db)

            self._identity.update(info)
            self._backoff.reset()
            logger.info(
                "listening on %s (Redis %s, db %d, notify '%s') for %s",
                redact_url(self._settings.local.url),
                info.version_str,
                db,
                flags,
                ", ".join(replication.patterns),
            )

            # Subscribed first, so nothing is missed between scan and events.
            if self._connected_once:
                if replication.reconcile_on_reconnect:
                    self._request_reconcile()
                else:
                    logger.warning("reconnected; events in between are lost")

            elif replication.reconcile_on_start:
                self._request_reconcile()

            self._connected_once = True

            async for notification in notifications.listen():
                if classify(notification.event_type) is EventAction.SYNC:
                    self.events += 1
                    self._dirty.put(notification.key, None)
