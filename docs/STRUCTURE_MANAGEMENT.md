# Reviewed target structure preparation (development)

Prepare missing SQL target tables from actual source catalog metadata, not approximate types guessed from the old DDL preview. In a task or a selected group of tasks, open **Prepare target tables**. Inspect each plan, review its SQL and differences, select eligible missing tables, and explicitly confirm before execution. The old read-only DDL preview remains available; it is never executed by the new endpoint.

## Scope and safety

- Supported: MySQL and MariaDB in all four same/cross-dialect combinations, plus PostgreSQL to PostgreSQL. Both endpoints must be existing database/schema connections. Unsupported SQL families, MongoDB, ClickHouse and Kafka require manual target setup.
- Create a missing table with exact supported source column types, nullability, primary key order, and explicit field renaming/exclusion. Do not exclude key fields. Tasks with value conversions need manual schema design. MySQL/MariaDB new text columns are explicitly normalized to utf8mb4_bin; custom PostgreSQL collations require manual setup.
- The output is a **replication table schema**, not a clone of the application database: no default expressions, auto-increment, identity/generated columns, sequences, secondary indexes, foreign keys, triggers, permissions or other application objects are copied. Generated/unsupported source columns are rejected by the connector contract. Existing targets can be reported as different even when still compatible with ordinary mapping validation. PostgreSQL default collation semantics depend on the destination database locale.
- An existing table is never altered. Differences identify absent/extra/changed fields, key order and column order. Unsupported existing tables or metadata permissions produce an explicit inspection error rather than guessing that the table is absent. No DROP, TRUNCATE, ALTER, automatic schema drift repair or source-side DDL is executed.
- Only tasks with no retained generation directory, no saved target identity, no active worker/queued retry, and no active use of the saved destination connection can create a target. A task that failed preflight before establishing a generation may be eligible. No task is automatically started.
- Each plan contains a digest of the task definition, physical source/target catalogs and the desired schema. Creation re-inspects and compares the digest, rechecks target scope and absence on the write connection, and generates the SQL server-side using a restricted identifier/type grammar. A concurrent target creator causes a conflict, not IF NOT EXISTS success. External schema changes can still race across distinct databases; review and run ordinary preflight before start.
- PostgreSQL uses transactional DDL and checks the resulting schema before committing. MySQL/MariaDB DDL auto-commits; if the response or verification fails, inspect the physical target before retrying. A batch is a series of independent create operations, not a distributed transaction. A partial result does not drop successfully created tables.

## API

`GET /api/tasks/{id}/structure` returns the desired and actual schema, status MISSING/MATCHED/DIFFERENT, create eligibility, warnings, generated CREATE TABLE SQL and opaque revision.

`POST /api/tasks/{id}/structure/create` accepts only the plan revision and explicit confirmation, e.g. `{"revision":"<reviewed revision>","confirm":true}`. It regenerates and checks the plan before executing. No arbitrary SQL API. Audit records record creation outcomes.

The batch wizard can fill missing target names with source names for supported SQL pairs. First create the independent task definitions, then select them in the task list and prepare target tables.

The real acceptance fixture creates and reviews missing replication tables, rejects stale source metadata and concurrent target creation, preserves existing target rows, verifies field mappings/types/nullability, and runs actual native snapshot, streaming delivery and restart recovery.
