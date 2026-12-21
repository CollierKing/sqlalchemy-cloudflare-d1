# Changelog

All notable changes to sqlalchemy-cloudflare-d1 will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


## [Unreleased]

### Added
### Changed
### Fixed


## [0.4.2]

### Security

- `extract()` field names that the dialect did not recognize were written into the SQL text, so an application passing untrusted input as the field name was open to SQL injection. Unknown fields now raise `CompileError`, as in SQLAlchemy's SQLite dialect. Raw `strftime` letters such as `extract("W", ...)` are no longer accepted; use the named field (`"week"`).

### Changed

- Python 3.10 or later is required. Python 3.9 reached end of life in October 2025, and the patched releases of several development dependencies no longer support it.

### Fixed

- `extract("week", ...)` and `extract("epoch", ...)` return the week number and Unix timestamp; before, they produced an invalid `strftime` format.


## [0.4.1]

### Fixed

- Preserve distinct positional values when multiple result columns share a name in synchronous and asynchronous REST connections ([#31](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/31)). Thanks to [@danielalyoshin](https://github.com/danielalyoshin) for [PR #34](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/pull/34).
- Recognize row-returning statements from D1's column metadata, including commented SQL, `VALUES`, and `EXPLAIN`, and make the async SQLAlchemy adapter follow the cursor description ([#32](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/32)). Thanks to [@danielalyoshin](https://github.com/danielalyoshin) for [PR #33](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/pull/33).
- Extend positional read results to synchronous and asynchronous Worker bindings, preserving duplicate columns, NULLs, and empty-result column names. Use a native JavaScript options object for D1's `raw()` API; keep writes on `all()` to preserve affected-row counts and generated IDs, including `WITH`-prefixed inserts ([PR #37](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/pull/37)).
- Correct Worker test-server readiness detection and process cleanup, and honor remote D1 bindings for the new integration tests.

### Added

- Unit and real-D1 regression coverage for Worker cursor results and duplicate columns through SQLAlchemy's async REST engine.


## [0.4.0]

### Added

- Cloudflare Hyperdrive support for Python Workers
  - `create_engine_from_hyperdrive()` builds a SQLAlchemy engine from a Hyperdrive binding, deriving the URL from the binding's connection fields
  - `hyperdrive_connection()` yields a connection while holding an isolate-wide `asyncio.Lock`, since concurrent synchronous driver I/O is unsupported in Workers
  - Driver is auto-detected from the binding's `scheme`, falling back to `connectionString`, and can be overridden with `driver=`
  - Engines use `NullPool`: a Worker cannot reuse sockets across requests, and Hyperdrive pools server-side
  - New `[hyperdrive]` extra installing `pg8000`, and `[hyperdrive-mysql]` installing `pymysql`, kept separate so a PostgreSQL deployment does not carry a MySQL driver
  - A missing driver raises an error naming the extra that provides it, rather than a bare import error from inside SQLAlchemy
  - `examples/workers-hyperdrive/` example Worker, verified both locally and deployed against a live Hyperdrive config
- 6 Worker integration tests and 22 unit tests covering the Hyperdrive path

### Notes

- No custom dialect is involved. Hyperdrive speaks the PostgreSQL and MySQL wire protocols, so SQLAlchemy's own `postgresql+pg8000` and `mysql+pymysql` do the work; this package supplies only the binding-to-engine glue.
- PostgreSQL via `pg8000` is the supported path. MySQL via `pymysql` is best effort — verified manually against MySQL 8, but with no automated coverage.
- `psycopg` is not supported: psycopg3 requires libpq, which the Workers Pyodide build does not provide.
- `asyncpg` and `aiomysql` cannot be used despite being Cloudflare's recommended drivers. They are async-only, and driving them from SQLAlchemy requires greenlet, which is unavailable in Python Workers. Only synchronous SQLAlchemy works.

### Fixed

- `__version__` in `sqlalchemy_cloudflare_d1` was stale at `0.3.1` while the package version had moved on; it now tracks the released version
- The Hyperdrive I/O lock is created per event loop rather than at import. On Python 3.9 `asyncio.Lock()` binds to whichever loop is current when constructed, so a module-level lock raised "attached to a different loop" under any other loop


## [0.3.11]

### Added

- Added REST API and Worker integration coverage for composite primary key DDL and constraint reflection

### Fixed

- Fixed composite primary key DDL emitting duplicate `PRIMARY KEY` clauses, which D1 rejects with `SQLITE_ERROR`
- Fixed foreign key reflection to include SQLAlchemy's expected `referred_schema` key
- Implemented unique constraint reflection for D1 tables, including inline and named table-level unique constraints


## [0.3.10]

### Added

- `UUID` and `Enum` column type support ([#24](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/24))
  - Added `D1UUID` type processor that converts `uuid.UUID` objects to hyphenated strings on bind and parses them back on result; supports UUID as primary key and nullable columns
  - Added `D1Enum` type processor that converts Python `enum.Enum` objects to their string values on bind and reconstructs them on result; supports both string-value enums and Python enum classes
  - Both types store as `TEXT` in D1 (SQLite-compatible)
  - Works in both REST API and Worker modes


## [0.3.9]

### Added

- Configurable base API URL for local D1 proxy support ([#22](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/22))
  - `Connection` and `AsyncConnection` now accept a `base_url` kwarg to override the Cloudflare endpoint
  - Falls back to the `CF_D1_BASE_URL` environment variable, then the default Cloudflare URL
  - Works with `create_engine(..., connect_args={"base_url": "http://localhost:8787"})` for the cleanest integration
  - Enables local development against a `wrangler dev` D1 proxy without modifying source code


## [0.3.8]

### Added

- `Time` column type support ([#18](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/18))
  - Added `D1Time` type processor that converts Python `time` objects to ISO 8601 strings on bind and parses them back on result
  - Supports nullable time columns, time filtering/comparison, and ORM usage
  - Works in both REST API and Worker modes

### Changed

- Updated README Type Mapping table to document all custom type processors (`D1Boolean`, `D1Date`, `D1Time`, `D1DateTime`, `D1LargeBinary`)


## [0.3.7]

### Added

- `Date` column type support ([#15](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/15))
  - Added `D1Date` type processor that converts Python `date` objects to ISO 8601 strings on bind and parses them back on result
  - Supports nullable date columns, date filtering/comparison, and ORM usage
  - Works in both REST API and Worker modes
  - Thanks to [@xelandernt](https://github.com/xelandernt) for the contribution ([PR #16](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/pull/16))


## [0.3.6]

### Fixed

- Fixed `D1_TYPE_ERROR` when inserting Python `datetime` objects ([#13](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/13))
  - D1 rejects Python `datetime` objects with `D1_TYPE_ERROR: Type 'object' not supported`
  - Added `D1DateTime` type processor that converts `datetime` to ISO 8601 strings on bind and parses them back on result
  - Supports timezone-aware datetimes (UTC and non-UTC offsets), nullable columns, and ORM usage
  - Works in both REST API and Worker modes


## [0.3.5]

### Fixed

- Fixed single-row query results being lost in `cursor.description` for WorkerConnection
  - When a query returned exactly 1 row via the D1 Worker binding, `fetchall()` returned `[]` and `cursor.description` contained data values instead of column names
  - Root cause: D1's `raw({columnNames: true})` inconsistently omits the column names header for single-row results in remote deployments
  - Switched Worker binding from `raw()` to `all()` API which returns structured objects with named keys, eliminating fragile header-row parsing
  - Empty SELECT results still correctly populate `cursor.description` via a guarded `raw()` fallback


## [0.3.4]

### Added

- LargeBinary column type support ([#8](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/8))
  - Added `Binary()` method to DBAPI classes for SQLAlchemy compatibility
  - Added `D1LargeBinary` type processor for automatic base64 decoding on retrieval
  - BLOB columns now properly compile as BLOB (not TEXT) and reflect as LargeBinary
  - Binary data can now be stored and retrieved correctly in both REST API and Worker modes

### Enhanced

- Additional test coverage for ON CONFLICT clauses ([#9](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/9))
  - Added tests for ON CONFLICT DO NOTHING
  - Added tests for composite unique constraints
  - Added tests for conditional updates with WHERE clause
  - Note: ON CONFLICT support was added in v0.3.0, now with comprehensive test coverage


## [0.3.3]

### Fixed

- Fixed Boolean columns returning strings instead of Python `bool` ([#6](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/6))
  - D1's API was converting Python booleans to strings (`"true"`/`"false"`) which broke filtering
  - Added `D1Boolean` type class with `bind_processor` (converts `True`/`False` to `1`/`0`) and `result_processor` (converts responses back to Python `bool`)
  - Boolean column filtering (`WHERE is_admin = True`) now works correctly
- Fixed NULL parameter handling in Python Workers
  - Python `None` was being converted to JavaScript `undefined` instead of `null`
  - D1 rejected `undefined` values with `D1_TYPE_ERROR`
  - Now uses `JSON.parse("null")` to get proper JavaScript `null` value


## [0.3.2]

### Fixed

- Fixed `NoSuchColumnError` when querying empty result sets ([#4](https://github.com/CollierKing/sqlalchemy-cloudflare-d1/issues/4))
  - Queries returning 0 rows no longer raise `NoSuchColumnError: Could not locate column in row for column`
  - Switched REST API from `/query` to `/raw` endpoint to get column metadata even on empty results
  - Switched Worker binding from `stmt.all()` to `stmt.raw({columnNames: true})` for reliable column metadata

### Changed

- REST API now uses `/raw` endpoint instead of `/query` for query execution
- Worker bindings now use `raw({columnNames: true})` instead of `all()` for result fetching
- `cursor.description` is now reliably populated with column names even when results are empty


## [0.3.1]

### Added

- `create_engine_from_binding()` function for full SQLAlchemy Core/ORM support inside Cloudflare Python Workers
- `SyncWorkerConnection` and `SyncWorkerCursor` classes for synchronous DBAPI-compatible interface in Workers
- `WorkerDBAPI` class providing DBAPI 2.0 module interface for Worker bindings
- Lazy loading for `CloudflareD1Dialect_async` to avoid requiring greenlet at import time (enables package use in Pyodide/Workers without greenlet)

### Changed

- Moved async dialect import to `__getattr__` for lazy loading, preventing ImportError in environments without greenlet

### Fixed

- D1 binding support now works with SQLAlchemy's `create_engine()` via `pyodide.ffi.run_sync()` for async-to-sync bridging


## [0.3.0]

### Changed

- Refactored compilers to inherit from SQLite base classes (`SQLiteCompiler`, `SQLiteDDLCompiler`, `SQLiteTypeCompiler`) instead of generic SQLAlchemy compilers for better SQLite compatibility

### Added

- Support for `INSERT ... ON CONFLICT DO UPDATE` (upsert operations) via SQLite dialect inheritance
- New unit tests for upsert compilation, DDL generation, and compiler inheritance

### Fixed

- Fixed duplicate PRIMARY KEY constraint in CREATE TABLE statements (was generating both inline and separate constraint)
- Fixed AUTOINCREMENT being incorrectly added to non-INTEGER PRIMARY KEY columns (D1 only supports AUTOINCREMENT on INTEGER PRIMARY KEY)


## [0.2.0]

### Added

- Python Worker binding support via `WorkerConnection` and `WorkerCursor` classes
- Async execution support for Workers with `execute_async()` method
- JsProxy to Python conversion for Pyodide/Workers runtime compatibility
- Example Python Worker demonstrating D1 integration
- Integration test suite for Python Workers


## [0.1.0] - Initial Release

### Added

- SQLAlchemy dialect for Cloudflare D1 (`cloudflare_d1://`)
- REST API connection support via `Connection` class (account_id, api_token, database_id)
- DBAPI 2.0 compliant interface with full exception hierarchy
- SQLite-compatible SQL compiler

---

## Release Template

When creating a new release, copy this template and fill in the details:

## [Version] - [Date]

### Added
- New features

### Changed
- Changes in existing functionality

### Deprecated
- Soon-to-be removed features

### Removed
- Now removed features

### Fixed
- Bug fixes

### Security
- Security vulnerability fixes
