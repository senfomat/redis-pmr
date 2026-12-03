"""Mutation transfer: reading keys from the local server, writing them to a target.

Both halves live here because they form one protocol, the *echo suppression*:

* Writing a deletion to a target raises a ``del`` event there, which the
  target's own redis-pmr would replicate back (possibly deleting a newer
  value). So the write sets an *echo marker* right before the ``DEL``.
* Reading a snapshot consumes the key's marker (``GETDEL``). A key that is
  gone and had a marker was deleted by another redis-pmr: that is an *echo*
  and is reported as ``None`` instead of a deletion.
* Writing a ``RESTORE`` raises no ``del`` event, so it drops a stale marker
  instead; otherwise the marker could suppress a later, genuine deletion.

The ``restore`` event itself is ignored by :mod:`redis_pmr.events`.
"""

from dataclasses import dataclass

from redis import exceptions as redis_errors
from redis.asyncio import Redis

from redis_pmr.config import ReplicationConfig


NO_EXPIRY = -1
KEY_MISSING = -2

_READ_COMMANDS = 3
_WRITE_COMMANDS = 2


@dataclass(frozen=True, slots=True)
class Mutation:
    """The state of a key to apply on a target.

    Attributes:
        key: The key.
        payload: DUMP payload, or None if the key does not exist (delete).
        expire_at_ms: Absolute expiry as unix time in ms, 0 for no expiry.

    """

    key: str
    payload: bytes | None
    expire_at_ms: int = 0

    @property
    def is_delete(self) -> bool:
        """True if the key has to be deleted on the target."""
        return self.payload is None


def echo_marker(replication: ReplicationConfig, key: str) -> str:
    """Name the marker key that flags a DEL of *key* as written by redis-pmr.

    Returns:
        The marker key.

    """
    return f"{replication.echo_marker_prefix}{key}"


def echo_marker_ttl_ms(replication: ReplicationConfig) -> int:
    """Get the marker lifetime.

    Returns:
        The lifetime in milliseconds (at least 1).

    """
    return max(1, int(replication.echo_marker_ttl * 1000))


async def read_mutations(
    client: Redis, keys: list[str], replication: ReplicationConfig
) -> list[Mutation | None]:
    """Read DUMP payload and absolute expiry of *keys* atomically.

    Every read also consumes the key's echo marker, so a stale marker can never
    suppress a later, genuine deletion.

    Returns:
        One mutation per key, in the same order; None for a deletion that
        another redis-pmr wrote (replicating it back would be an echo).

    """
    async with client.pipeline(transaction=True) as pipe:
        for key in keys:
            pipe.dump(key)
            pipe.pexpiretime(key)
            pipe.getdel(echo_marker(replication, key))

        results = await pipe.execute()

    mutations: list[Mutation | None] = []

    for index, key in enumerate(keys):
        start = _READ_COMMANDS * index
        payload, expire_at, marker = results[start : start + _READ_COMMANDS]

        if payload is None or expire_at == KEY_MISSING:
            mutations.append(None if marker is not None else Mutation(key, None))
        else:
            expiry = 0 if expire_at == NO_EXPIRY else int(expire_at)
            mutations.append(Mutation(key, payload, expiry))

    return mutations


async def write_mutations(
    client: Redis, mutations: list[Mutation], replication: ReplicationConfig
) -> list[Exception | None]:
    """Apply *mutations* on the server behind *client*.

    A connection error or timeout is raised: nothing can be assumed about the
    batch, so the caller must retry all of it.

    Returns:
        One outcome per mutation, in the same order: None on success, the
        error for a failed key.

    """
    async with client.pipeline(transaction=False) as pipe:
        for mutation in mutations:
            marker = echo_marker(replication, mutation.key)

            if mutation.payload is None:
                pipe.set(marker, b"1", px=echo_marker_ttl_ms(replication))
                pipe.delete(mutation.key)
            else:
                pipe.delete(marker)
                pipe.restore(
                    mutation.key,
                    mutation.expire_at_ms,
                    mutation.payload,
                    replace=True,
                    absttl=True,
                )

        results = await pipe.execute(raise_on_error=False)

    for result in results:
        if isinstance(
            result, (redis_errors.ConnectionError, redis_errors.TimeoutError)
        ):
            raise result

    outcomes: list[Exception | None] = []

    for index in range(len(mutations)):
        start = _WRITE_COMMANDS * index
        pair = results[start : start + _WRITE_COMMANDS]
        outcomes.append(next((r for r in pair if isinstance(r, Exception)), None))

    return outcomes
