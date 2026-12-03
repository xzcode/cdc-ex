# Experimental fixed-membership shared native capture (development)

EX CDC includes a new CLI-only shared capture group mode. The current published rc.3 does not include this mode. It is independent from the existing server's task management; no automatic conversion of existing tasks or management UI lifecycle control is provided.

## Supported scope

MySQL or MariaDB source, a fixed set of distinct tables in the same configured database, and MySQL/MariaDB targets. All source options except table must be identical (including one dedicated replication client ID). Members have distinct IDs and physical sources/destinations. No member can write to another selected source table. Each table has its own existing mapping rules, journal budget, batch size, retry limit and delivery worker. At least two members; no fixed member-count maximum. The configuration file has a 1 MiB input budget. Provision JVM memory, file descriptors, database connections and disk accordingly.

All members use the same initial/no_data capture mode. Empty initial targets and normal per-member preflight are required. Operators must reserve the source replication client ID and destination ownership across all server/CLI processes; this separate CLI process cannot fence resources used by another data directory or deployment. Existing tasks must not simultaneously own these resources. No automatic target creation in the group runner.

## Run

Copy [examples/shared-capture.json](../examples/shared-capture.json) to an owner-only configuration file outside Git. Set credentials and the physical endpoints. Choose a completely new dedicated data directory. Do not put this group in an existing task or management-server state directory.

```sh
chmod 600 group.json
CDC_MODE=shared-capture \
CDC_SHARED_GROUP_FILE="$PWD/group.json" \
CDC_DATA_DIR=/persistent/ex-cdc/group-orders \
java -jar ex-cdc.jar
```

One Debezium engine and native replication session capture all selected tables. The group directory owns the source offsets/history, an immutable manifest digest and each member's journal/receipts. Member journals are deliberately fingerprinted differently from ordinary single-table tasks. Keep the complete directory intact.

## Durability and failure behavior

A native batch is routed deterministically by namespace. All affected member appends must finish durably before the native receiver returns and Debezium can acknowledge the source position. Partial appends before a crash or capacity rejection are replayed using stable event identities; existing durable receipts deduplicate them. Each target acknowledges its own journal only after its sink confirms the batch. There is no promise of cross-table atomic sink delivery or exactly-once target execution.

Delivery failures stop that member after its configured consecutive failure budget. Other members can continue, with the blocked member's captured events retained locally, until its queue reaches a resource budget. If a member cannot accept the next batch, the source position is not acknowledged; the whole capture stream may wait or block. All blocked delivery members block the group. Fix the target and restart the entire group process explicitly. Do not delete or reset a queue or offset. Restart verifies the manifest, exact membership, physical schema and all member journals before opening capture. An interrupted group snapshot, expired offsets or a missing member journal requires explicit review. New tables are not enrolled automatically; no online join/leave or independent member restart.

The group owns a separate directory lock. This is not distributed HA or a substitute for the operator's external resource ownership. Shutdown attempts to close capture and join delivery workers before releasing local locks; a cleanup failure is reported and must be reviewed. The existing per-batch source schema/identity checks remain in place for every selected table, so actual resource savings must be measured beyond the number of native sessions.

## Acceptance

`CDC_TEST_SOURCE_TYPE=MYSQL bash scripts/shared-capture-smoke.sh "$JAR"` (or MARIADB). The fixture observes one native Binlog Dump session for two real tables, interrupts one target via a local TCP proxy, checks independent delivery and retained backlog, hard-crashes/restarts, verifies exact destination rows and journal counters, rejects changed membership/missing state/concurrent ownership, and blocks on selected-table schema drift. A unit test rejects a partially routed batch, compacts the already persisted lane, and verifies deduplication on full replay. See the exact CI run for results; no CPU/memory reduction is inferred from one session-count test.
