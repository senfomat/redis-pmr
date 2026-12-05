# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.4.0] - 2026-12-05

### Changed

- `replication.reconcile_on_start` now defaults to `true`: every start pushes all matching keys to all nodes, which recovers buffers lost by a restart. Set it to `false` to restore the old behavior.

### Documentation

- Added a section on longer node outages to the README.

## [0.3.0] - 2026-12-05

### Changed

- Replaced the term "multi-master" with "multi-primary" in the docs, CLI help and package description.

## [0.2.2] - 2026-12-05

### Documentation

- Added `config-minimal.example.toml` with only the required settings.

## [0.2.1] - 2026-12-03

### Changed

- Gathered the echo suppression (snapshot read and `RESTORE`/`DEL` write) in the new `mutation_io` module.
- Shared the server verdicts (`judge_local`, `judge_target`) between the runtime and `--check`, so both report the same wording.
- Extracted the `Reconciler` from `SourceListener` into `reconcile.py`; reconciles are merged and retried.
- Shared the connection retry logging of the listener and the targets via `Backoff.retry_after`.
- A target that is the local server now logs `self (detected by run_id), skipped`.
- `--check` keeps the local server info when the local server is too old, so target checks still apply the RDB test.

### Documentation

- Added `GLOSSARY.md` and updated the module table in the README.

## [0.2.0] - 2026-11-15

### Changed

- Upgraded locked dependencies (pydantic 2.14.3, pydantic-settings 2.16.3, click 8.5.1, …).
- Updated the author email address.

## [0.1.0] - 2026-11-15

### Added

- Key-level multi-master replication for Redis via keyspace notifications.
- Echo suppression for replicated deletes, reconcile via `SCAN`, `--check` preflight, and an `INSTALL.md` for Linux deployments.
