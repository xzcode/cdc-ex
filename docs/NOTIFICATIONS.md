# External alert delivery (development after rc.3)

The operations center can send new alert openings to SMTP and HTTPS Webhook destinations, independently of the CDC workers. Both channels are disabled unless configured at service startup. No historical alert replay, test delivery to production, arbitrary HTTP callback URL from the UI, or inbound network listener is introduced.

## Configure channels

Supply environment values outside source control. Existing Compose files forward these fields.

```dotenv
CDC_ALERT_WEBHOOK_URL=https://alerts.example.invalid/ex-cdc
CDC_ALERT_WEBHOOK_SECRET=replace-with-shared-signing-secret
# optional bearer credential
CDC_ALERT_WEBHOOK_BEARER=

CDC_ALERT_SMTP_HOST=smtp.example.invalid
CDC_ALERT_SMTP_PORT=587
CDC_ALERT_SMTP_TLS=STARTTLS
CDC_ALERT_SMTP_USER=service-account
CDC_ALERT_SMTP_PASSWORD=replace-me
CDC_ALERT_SMTP_FROM=alerts@example.invalid
CDC_ALERT_SMTP_TO=ops@example.invalid,admin@example.invalid

CDC_ALERT_MAX_ATTEMPTS=5
```

SMTP uses required STARTTLS or implicit SSL (set port 465 for SSL). TLS certificate/hostname verification is mandatory for both channels; configure JVM trust for a private CA. The webhook URL must be HTTPS, without user info, query, or fragment; redirects are disabled. For URLs with a secret path, keep the URL in a protected environment file. The optional HMAC signature is `sha256=<hex>` of `timestamp + "." + raw UTF-8 JSON request body` using HMAC-SHA256. Timestamp is in `X-EX-CDC-Timestamp`, signature in `X-EX-CDC-Signature`, and the stable delivery UUID in `Idempotency-Key`. Optional bearer authentication uses Authorization. Receiver should verify timestamp freshness, signature and event-ID deduplication.

Only the sanitized task ID, alert ID, condition/code, opening time, product and stable event ID are transmitted. No connection configuration, database rows, passwords or raw driver errors are included. SMTP messages include a stable Message-ID across retries. Recipient configuration remains operator-controlled.

## Delivery and recovery

A new alert and its outbox records are committed together in local operations.db. Repeated observations and acknowledging an alert do not enqueue another opening. Previously observed alerts are not backfilled when enabling a channel. The dispatcher attempts independently from capture, without holding the SQLite lock during network I/O. A delivery response in HTTP 2xx or successful SMTP acceptance is marked SENT, not proof that a human read the notification. HTTP 408/429/5xx and network/SMTP transport exceptions retry; other HTTP responses and SMTP authentication failures are terminal. The attempt budget is configurable from 1–20; retry starts at ten seconds with exponential backoff to one hour.

After interruption, an in-flight record becomes pending with its previous attempt count and stable event ID. Duplicate delivery is possible when a remote service accepted a message before the local acknowledgement was persisted. A changed or disabled destination cancels old pending deliveries rather than transmitting them to a new recipient. The delivery history is pruned under the existing operational retention policy after the associated alert is closed. Pending/failed open-alert records are not automatically discarded. Keep the local directory persistent. There is no fixed task-count quota; provision adequate storage for operations and notifications.

The authenticated endpoint `GET /api/operations/notifications` returns configured channel types, status counts, the last 100 sanitized delivery records and worker status. The operations UI displays these, without showing destination credentials. Actual service configuration changes require a restart. The real protocol fixture uses a private local CA, HTTPS receiver (503 followed by 204), TLS SMTP receiver, real packaged server, a failed task, and a hard restart; no external mail service or recipient is contacted.
