# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

- - -
## v0.10.0 - 2026-11-29
#### Features
- (**config**) select the database backend - (59461a1) - Aza Maulana
- (**repo**) add the SQLite metadata repository - (3df0c03) - Aza Maulana
- (**session**) add the SQLite session store - (fae1495) - Aza Maulana
- <span style="background-color: #d73a49; color: white; padding: 2px 6px; border-radius: 3px; font-weight: bold; font-size: 0.85em;">BREAKING</span>(**storage**) add a PostgreSQL metadata backend - (b876782) - Aza Maulana
#### Bug Fixes
- (**backend**) preserve newer flood guard deadline - (5955225) - Aza Maulana
- (**backend**) reject over-long memory write bodies - (15f04e3) - Aza Maulana
- (**ci**) install zizmor from its GitHub repository - (171115f) - Aza Maulana
- (**mise**) install zizmor from the GitHub backend - (51288b4) - Aza Maulana
- (**s3**) keep the original copy error after cleanup fails - (5de1863) - Aza Maulana
- (**s3**) report corrupt metadata during bulk delete - (0578152) - Aza Maulana
- (**s3**) release blob refs when copy fails - (d86dc70) - Aza Maulana
- (**session**) accept an empty channel set - (aa8a387) - Aza Maulana
- (**session**) use a multi-thread runtime for SQLite queries - (3239acf) - Aza Maulana
- (**smolvm**) make init fail on broken tools and flush the disk - (997b181) - Aza Maulana
- (**storage**) serialize SQLite writers - (f1a31ab) - Aza Maulana
- (**telemetry**) always shut down exporters on flush - (3f5da16) - Aza Maulana
#### Documentation
- (**api**) document error conditions for public functions - (baf3676) - Aza Maulana
- (**readme**) refresh the test counts - (4de89e7) - Aza Maulana
- (**readme**) document the SQLite backend - (7f4c216) - Aza Maulana
- (**smolvm**) describe the mise data directory and the init guards - (3b1249b) - Aza Maulana
- (**storage**) document the SQLite connection settings - (fc8881a) - Aza Maulana
- document the PostgreSQL backend and database_url - (f129da6) - Aza Maulana
#### Tests
- (**backend**) cover flood guard deadline extension - (be69822) - Aza Maulana
- (**backend**) make log capture deterministic - (a949265) - Aza Maulana
- (**repo**) cover concurrent writes on both backends - (77dbffe) - Aza Maulana
- (**repo**) cover both metadata backends - (b4812b2) - Aza Maulana
#### Build system
- (**deps**) add optional sea-orm - (24936de) - Aza Maulana
#### Refactoring
- <span style="background-color: #d73a49; color: white; padding: 2px 6px; border-radius: 3px; font-weight: bold; font-size: 0.85em;">BREAKING</span>(**api**) return typed errors from constructors - (f6f7cb4) - Aza Maulana
- (**lints**) clear low-risk pedantic warnings - (f876938) - Aza Maulana
- (**repo**) drop the old repository paths - (01841cc) - Aza Maulana
- (**s3**) use checked numeric conversions - (08a198a) - Aza Maulana
- (**sql**) use map_or for prefix length - (5be26b8) - Aza Maulana
- (**storage**) abstract the metadata store - (23b9e27) - Aza Maulana
#### Miscellaneous Chores
- (**deps**) remove unused ran dependency - (4ca1285) - Aza Maulana

- - -

## Unreleased
#### Features
- (**storage**) add an optional SQLite metadata backend. redb remains the default.
- (**storage**) add an optional PostgreSQL metadata backend. It joins redb and SQLite as a third metadata store.
- (**config**) add `database_backend`. It accepts `redb`, `sqlite`, `postgres`, or `postgresql` and reads from the CLI, `TELE_S3_DATABASE_BACKEND`, or TOML.
- (**session**) store Telegram session state in the selected backend.
- (**storage**) serialize SQLite writes with `BEGIN IMMEDIATE`, WAL journal mode, and a busy timeout. Concurrent writers wait for the write lock instead of failing.
- (**storage**) serialize PostgreSQL object writes with a transaction-level advisory lock on `bucket/key`. The lock runs before the write condition is read.
- (**storage**) store every `size` column as `BIGINT` on PostgreSQL. A 2 GiB object no longer overflows a signed 32-bit column. The public API keeps the `u32` bound.
#### Changed
- **Breaking:** `database_url` replaces `database_path` for every backend. For `redb` and `sqlite` the value is a filesystem path. For `postgres` it must start with `postgres://` or `postgresql://`. The setting reads from the CLI `--database-url`, `TELE_S3_DATABASE_URL`, or TOML. The old `database_path`, `--database-path`, and `TELE_S3_DATABASE_PATH` names are removed.
- The redb file, the SQLite file, and the PostgreSQL database are separate stores. No data moves between them.
- The default Cargo feature set includes `sqlite` and `postgres`. A `--no-default-features` build has only redb.
#### Documentation
- Document the backend setting, `database_url`, and the separate stores.

## v0.9.0 - 2026-11-22
#### Features
- (**ci**) port the init Rust CI infrastructure - (e9d910b) - Aza Maulana
- (**release**) run the version bump in a smolvm clone - (1dcc61d) - Aza Maulana
- (**smolvm**) scope resources and cleanup to one checkout - (6f61ee3) - Aza Maulana
#### Bug Fixes
- (**ci**) restore the release gate on the ported checks workflow - (5fe050d) - Aza Maulana
- (**ci**) adapt the ported checks to this repository - (3154f3b) - Aza Maulana
- (**deps**) ignore unmaintained chrono advisory - (807757f) - Aza Maulana
- (**release**) trust the workspace git dir in the release clone - (0afeef9) - Aza Maulana
- (**release**) trust the guest workspace in the release clone - (e4b0dff) - Aza Maulana
- (**s3**) report content range for ranged get - (f20472d) - Aza Maulana
- (**smolvm**) exclude build and toolchain caches from the upload - (888cfb1) - Aza Maulana
- (**smolvm**) exclude the workspace temp dir from the upload - (cc95196) - Aza Maulana
#### Documentation
- (**changelog**) add the Cocogitto separator - (cd7f0f8) - Aza Maulana
- (**release**) document the sandbox release flow - (f978723) - Aza Maulana
- (**release**) pair cog with cargo-dist - (a208f21) - Aza Maulana
- (**smolvm**) reconcile the network and cleanup guidance - (0cd8a70) - Aza Maulana
- replace example secrets and fix editorconfig padding - (5c927ff) - Aza Maulana
#### Tests
- (**admin**) replace the AWS-shaped credential sentinel - (ef6f224) - Aza Maulana
#### Build system
- (**smolvm**) support remote owner - (d476af9) - Aza Maulana
#### Continuous Integration
- (**githook**) drop the redundant commit-msg hook - (0a9fc70) - Aza Maulana
- (**github**) adopt the init release workflow - (58c2ae8) - Aza Maulana
- (**release**) restore cargo-dist and container pipelines - (ab5b22f) - Aza Maulana
#### Refactoring
- <span style="background-color: #d73a49; color: white; padding: 2px 6px; border-radius: 3px; font-weight: bold; font-size: 0.85em;">BREAKING</span>(**smolvm**) rename SMOLVM_SERVE_ADDR to SMOLVM_ADDR - (9e07cb0) - Aza Maulana
#### Miscellaneous Chores
- (**reuse**) drop stale paths - (e86a542) - Aza Maulana
- (**smolvm**) ignore local smolvm cache and runtime state - (d739004) - Aza Maulana

- - -


## [0.8.0] - 2026-11-14

This is the first changelog entry. It covers the changes since 0.7.1.

### Changed

- **Breaking:** This release replaces the SQLite and SeaORM metadata store with redb. The S3 metadata and the Telegram session now live in one redb file. An existing `storage.db` file is ignored. The service does not read or import SQLite data.
- **Breaking:** The `database_path` setting replaces `database_uri`. The new setting names the redb file.
- A new layered resolver reads every setting from the CLI flag, the environment variable, the TOML file, and the built-in default, in that order. A bad environment value logs a warning and falls through to the next source. A bad CLI or TOML value stops start-up with an error that names the setting.
- The `--config` flag or `TELE_S3_CONFIG` selects the TOML file. The code does not search for `config.toml` when neither source gives a path.
- The container image runs as the non-root user `nonroot` (UID/GID 65532) from a pinned base image digest. The image uses `/data` as the working directory.

### Removed

- **Breaking:** The environment-variable aliases are removed. The old names no longer set a value. Use these names instead:
  - `TELEGRAM_MAX_CONCURRENT_REQUESTS` → `TELE_S3_MAX_CONCURRENT_REQUESTS`
  - `TELEGRAM_IO_TIMEOUT_SECS` → `TELE_S3_IO_TIMEOUT_SECS`
  - `TELEGRAM_MAX_ATTEMPTS` → `TELE_S3_MAX_ATTEMPTS`
  - `OTEL_EXPORTER_OTLP_ENDPOINT` → `TELE_S3_OTLP_ENDPOINT`

### Fixed

- Multipart completion now rejects a part below 5 MiB with `EntityTooSmall` when the part is not the last part. A single short part and a short last part remain valid.
