"""Server prerequisite checks.

The rules live in two pure functions, :func:`judge_local` and
:func:`judge_target`, working on facts already read from the servers. The
listener, the targets and ``--check`` all consume the same verdicts, so the dry
run cannot drift from what happens at runtime.
"""

import asyncio
import logging
from dataclasses import dataclass
from enum import StrEnum

from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from redis_pmr.clients import create_client, redact_url
from redis_pmr.config import NodeConfig, Settings, format_version, parse_version


logger = logging.getLogger(__name__)

# K: keyspace channel; g: generic (del, expire, rename, ...); type classes.
REQUIRED_NOTIFY_FLAGS = "Kg$lshzt"
ALL_CLASSES_ALIAS = "A"
ALL_CLASSES = "g$lshztdxea"


class PreflightError(Exception):
    """A server does not meet the requirements."""


class Status(StrEnum):
    """Outcome category of a server check."""

    OK = "ok"
    SELF = "self"
    FIXABLE = "fixable"
    REJECTED = "rejected"


@dataclass(frozen=True, slots=True)
class Verdict:
    """The judgement about one server.

    Attributes:
        status: ``OK`` (usable), ``SELF`` (a target that is the local server),
            ``FIXABLE`` (the local server needs notify flags set, which
            ``manage_notify_config`` allows) or ``REJECTED``.
        message: Human-readable explanation, used by logs and ``--check``.

    """

    status: Status
    message: str

    @property
    def ok(self) -> bool:
        """True unless the server is rejected."""
        return self.status is not Status.REJECTED


@dataclass(frozen=True, slots=True)
class ServerInfo:
    """Identity and version of a Redis server."""

    version: tuple[int, ...]
    run_id: str | None

    @property
    def version_str(self) -> str:
        """The version as dotted string."""
        return format_version(self.version)


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Outcome of checking one server."""

    name: str
    ok: bool
    message: str


def _text(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


async def fetch_server_info(client: Redis) -> ServerInfo:
    """Read version and run id from ``INFO server``.

    Returns:
        The server's version and run id.

    """
    info = await client.info("server")
    run_id = info.get("run_id")
    return ServerInfo(
        version=parse_version(_text(info["redis_version"])),
        run_id=_text(run_id) if run_id else None,
    )


def _too_old(info: ServerInfo, minimum: tuple[int, ...]) -> Verdict | None:
    if info.version >= minimum:
        return None

    msg = (
        f"Redis {info.version_str} is too old, at least "
        f"{format_version(minimum)} is required"
    )
    return Verdict(Status.REJECTED, msg)


def _is_same_server(first: ServerInfo, second: ServerInfo) -> bool:
    return first.run_id is not None and first.run_id == second.run_id


def _is_rdb_compatible(source: ServerInfo, target: ServerInfo) -> bool:
    # RESTORE rejects payloads of a newer RDB format, so the target must not be
    # older than the source (compared by major.minor).
    return target.version[:2] >= source.version[:2]


def _expand_notify_flags(flags: str) -> set[str]:
    expanded = set(flags.replace(ALL_CLASSES_ALIAS, ""))

    if ALL_CLASSES_ALIAS in flags:
        expanded |= set(ALL_CLASSES)

    return expanded


def _missing_notify_flags(current: str) -> str:
    present = _expand_notify_flags(current)
    return "".join(flag for flag in REQUIRED_NOTIFY_FLAGS if flag not in present)


def judge_local(
    info: ServerInfo, notify_flags: str, *, minimum: tuple[int, ...], manage: bool
) -> Verdict:
    """Judge the local server (the replication source).

    Args:
        info: The local server's version and run id.
        notify_flags: Its current ``notify-keyspace-events`` value.
        minimum: The minimum server version.
        manage: Whether missing notify flags may be set by redis-pmr.

    Returns:
        ``REJECTED`` if too old or flags are missing and must not be set,
        ``FIXABLE`` if flags are missing and may be set, otherwise ``OK``.

    """
    if (rejected := _too_old(info, minimum)) is not None:
        return rejected

    message = f"Redis {info.version_str}, notify-keyspace-events '{notify_flags}'"

    if missing := _missing_notify_flags(notify_flags):
        if manage:
            return Verdict(
                Status.FIXABLE, f"{message}, missing '{missing}' (will be set)"
            )

        return Verdict(
            Status.REJECTED,
            f"{message}, missing '{missing}' (manage_notify_config is disabled)",
        )

    return Verdict(Status.OK, message)


def judge_target(
    local: ServerInfo | None, info: ServerInfo, *, minimum: tuple[int, ...]
) -> Verdict:
    """Judge a remote node as target of the local server's payloads.

    Args:
        local: The local server, None if unknown (only the version is checked).
        info: The node's version and run id.
        minimum: The minimum server version.

    Returns:
        ``SELF`` if the node is the local server (same run id), ``REJECTED``
        if it is too old or cannot RESTORE the local payloads, otherwise
        ``OK``.

    """
    if local is not None and _is_same_server(local, info):
        return Verdict(Status.SELF, "self (detected by run_id), skipped")

    if (rejected := _too_old(info, minimum)) is not None:
        return rejected

    if local is not None and not _is_rdb_compatible(local, info):
        msg = (
            f"Redis {info.version_str} cannot RESTORE payloads of the local "
            f"Redis {local.version_str}; upgrade this node"
        )
        return Verdict(Status.REJECTED, msg)

    return Verdict(Status.OK, f"Redis {info.version_str}")


async def read_notify_flags(client: Redis) -> str:
    """Read the current notify-keyspace-events value.

    Returns:
        The configured flags (possibly empty).

    Raises:
        PreflightError: If the value cannot be read (e.g. missing ACL rights).

    """
    try:
        config = await client.config_get("notify-keyspace-events")
    except ResponseError as error:
        msg = f"cannot read notify-keyspace-events: {error}"
        raise PreflightError(msg) from error

    return _text(next(iter(config.values()), b""))


async def ensure_notify_flags(client: Redis, current: str) -> str:
    """Add the flags *current* lacks via CONFIG SET, keeping existing ones.

    Meant for a ``FIXABLE`` verdict of :func:`judge_local`.

    Returns:
        The effective notify-keyspace-events value.

    Raises:
        PreflightError: If the flags cannot be set (e.g. missing ACL rights).

    """
    if not (missing := _missing_notify_flags(current)):
        return current

    wanted = current + missing

    try:
        await client.config_set("notify-keyspace-events", wanted)
    except ResponseError as error:
        msg = f"cannot set notify-keyspace-events to '{wanted}': {error}"
        raise PreflightError(msg) from error

    logger.info("notify-keyspace-events changed from '%s' to '%s'", current, wanted)
    return wanted


async def _check_local(settings: Settings) -> tuple[CheckResult, ServerInfo | None]:
    client = create_client(settings.local, settings, retry=False)

    try:
        info = await fetch_server_info(client)
        flags = await read_notify_flags(client)
    except (RedisError, OSError, PreflightError) as error:
        return CheckResult("local", ok=False, message=str(error)), None
    finally:
        await client.aclose()

    verdict = judge_local(
        info,
        flags,
        minimum=settings.replication.min_version,
        manage=settings.local.manage_notify_config,
    )
    return CheckResult("local", ok=verdict.ok, message=verdict.message), info


async def _check_node(
    settings: Settings, node: NodeConfig, local: ServerInfo | None
) -> CheckResult:
    name = node.name

    if name == settings.node:
        return CheckResult(name, ok=True, message="self (configured), skipped")

    client = create_client(node, settings, retry=False)

    try:
        info = await fetch_server_info(client)
    except (RedisError, OSError) as error:
        message = f"unreachable ({redact_url(node.url)}): {error}"
        return CheckResult(name, ok=False, message=message)
    finally:
        await client.aclose()

    verdict = judge_target(local, info, minimum=settings.replication.min_version)
    return CheckResult(name, ok=verdict.ok, message=verdict.message)


async def run_check(settings: Settings) -> list[CheckResult]:
    """Check the local server and all nodes without changing anything.

    Returns:
        One result for the local server followed by one per node.

    """
    local_result, local = await _check_local(settings)
    node_results = await asyncio.gather(
        *(_check_node(settings, node, local) for node in settings.nodes)
    )
    return [local_result, *node_results]
