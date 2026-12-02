# Operations center (post-rc.3 development)

EX CDC adds a server-side operations center, independent of the live browser session. The published rc.3 release does not include this module; use the validated development build or a subsequent release.

## Persistent telemetry and alerts

The server samples active worker counters with a monotonic elapsed clock and a per-worker generation marker. Samples are stored in the local `CDC_DATA_DIR/operations.db` SQLite database, regardless of the chosen control repository. This node-local file contains monitoring history, alert codes/timestamps and operational recovery policies, not credentials or change payloads. It is included in the normal stopped-directory backup and retained through offline control-store migration. No change to the CDC journal, source offsets or existing management database tables.

Environment settings (Compose forwards them):
- `CDC_MONITOR_INTERVAL_SECONDS`: 60 by default, 5–300.
- `CDC_MONITOR_RETENTION_DAYS`: 30 by default, 1–90.
- `CDC_MONITOR_MAX_MIB`: 256 by default, 16–4096; logical SQLite used-page budget for history. History writes stop if that budget or the 128 MiB free-disk guard is reached; unresolved alerts and policy settings are retained. This is not a physical disk quota. Expired history/closed alerts are pruned, and free pages may be reused. Collection failures appear in the history response and do not intentionally stop independent CDC workers.

Aggregate and individual active-task series are available. The first sample of a worker or a long gap has unknown rates; rates are durable counter deltas, not estimates from wall time or sequence IDs. The history query aggregates samples into at most about 241 time buckets; incomplete rate coverage is marked and the chart draws gaps. Pending counts refer to observed active workers; the maximum last-delivery event age per bucket is not current source lag. No historic data before this module is fabricated.

The in-app alert center records observed BLOCKED and RETRYING states. A repeated task/condition/code is deduplicated; a changed code opens a new alert. Acknowledgement is durable and does not change task state. Cleared conditions are retained for the configured retention interval. The later external delivery module supports deployment-configured SMTP and HTTPS Webhook for new alert openings; see [NOTIFICATIONS.md](NOTIFICATIONS.md). SMS is not supported.

## Safe automatic recovery

Default: off, configured separately for each existing task. The policy persists locally. When enabled, automatic restarts are limited to typed network connection failures in an existing task generation, after verified worker cleanup (or failure during preflight, before opening the worker). An unclassified error, schema/type/identity/checkpoint/history/capacity fault, authentication/TLS error or failed cleanup requires operator review. Automatic starts reuse the existing task ID, resolved configuration and ordinary preflight; they never delete journal state or reset a source position.

Each manual start begins a new attempt budget (default 3, configurable 1–10). Initial delay defaults to 10 seconds (5–300); delay doubles up to 300 seconds. A failed recovery submission is not silently looped. While a retry is scheduled, edits to the relevant connection are blocked. Explicit pause/stop, including bulk pause/stop, cancels a pending retry. The policy form can cancel the scheduled retry without changing the task state or policy; disabling the policy also cancels it. A service restart retains policies and alert history but does not automatically start pending retries or previously running tasks; the operator explicitly reviews and starts them. A draft/copy starts with recovery disabled.

## Authenticated API

- GET /api/tasks/{id}/recovery -> policy, attemptsUsed, nextRetryAt.
- PUT /api/tasks/{id}/recovery with {"enabled":true,"maxAttempts":3,"initialDelaySeconds":10}.
- POST /api/tasks/{id}/recovery/cancel.
- GET /api/operations/history?minutes=1440&taskId=optional-id -> bounded bucket series, interval, retention and collection status. Omit taskId for aggregate.
- GET /api/operations/alerts?openOnly=true&limit=200 -> total matching count and alert records (limit at most 1000 per response).
- POST /api/operations/alerts/{id}/ack.

The real MySQL fixture uses an isolated TCP target proxy to interrupt the target without stopping source capture. It verifies actual replay after automatic restart, cancellation, service restart with durable history and explicit recovery review, acknowledgement persistence and schema-fault blocking. Actual browser acceptance exercises the policy form and operations navigation. See CI for execution results.

If native worker cleanup fails, the task reports `STATE_CLOSE_FAILED` and is fenced from both manual and automatic starts for the remainder of that server process. Restart the service, review retained checkpoints and manually start only after recovery checks succeed. This is deliberately conservative; a network error combined with uncertain cleanup is not automatically retried.
