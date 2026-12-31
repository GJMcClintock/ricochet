# Notifications

Ricochet can send a message when a sync run fails, finishes partially, or (optionally) succeeds. Notification channels are workspace-scoped, managed in the **Notifications** page of the UI, through the API, or as code in `ricochet.yml`. Supported kinds: Slack incoming webhooks, Microsoft Teams Workflows webhooks, and email over SMTP.

By default a channel notifies on **failed** and **partial** runs. **Success** is opt-in per channel.

## Events

| Event | When it fires |
|---|---|
| `failed` | The run failed before completion. |
| `partial` | The run finished, but one or more records were rejected. |
| `success` | The run finished with no rejected records. |

`events` is a subset of `["failed", "partial", "success"]`; omitting it defaults to `["failed", "partial"]`. Channels can be paused with `enabled: false`; paused channels are skipped.

## Slack incoming webhook

1. Create or open a Slack app at <https://api.slack.com/apps>.
2. Enable **Incoming Webhooks** and click **Add New Webhook to Workspace**.
3. Pick the target channel and copy the webhook URL (`https://hooks.slack.com/services/...`).
4. In Ricochet, add a **Slack** notification with that URL (or set `SLACK_WEBHOOK_URL` in your environment for `ricochet.yml`).
5. Click **Test** or call the test endpoint to confirm delivery.

## Microsoft Teams Workflows webhook

Microsoft retired Office 365 connector (Incoming Webhook) URLs in May 2026. Use a Teams **Workflow** instead:

1. In the Teams channel, open **Workflows**.
2. Choose the template **“When a Teams webhook request is received”** and follow the prompts, then add a **Post card** action (Ricochet sends an Adaptive Card payload).
3. Set the trigger authentication to **“Anyone”** — Ricochet sends no `Authorization` header, only the Workflow URL.
4. Copy the Workflow webhook URL (`https://...logic.azure.com/workflows/...`) into a **Microsoft Teams** notification.
5. Click **Test** to verify.

Treat the Workflow URL like a password: anyone with it can post to the channel. It is encrypted at rest and never returned by the API. To rotate it, recreate the workflow (or regenerate its trigger URL) and update the channel in Ricochet or `ricochet.yml`; `apply` detects the changed config fingerprint and updates the channel in place.

## Email over SMTP

Email channels send through the SMTP server you configure:

```json
{
  "host": "smtp.example.com",
  "port": 587,
  "username": "apikey",
  "password": "…",
  "from": "alerts@example.com",
  "to": ["ops@example.com", "oncall@example.com"],
  "tls": "starttls"
}
```

- `host`, `port`, `from`, and `to` are required; `to` is a non-empty list of addresses.
- `tls` is `starttls` (default, typically port 587) or `implicit` (typically port 465).
- `username` and `password` are optional, but must be provided together.
- Use an app password or SMTP credential with send-only scope where your provider supports it.
- The server validates the config shape; invalid configs are rejected with an error instead of being saved.

## Config as code (`ricochet.yml`)

```yaml
version: 1
notifications:
  - name: ops-slack
    kind: slack
    config:
      webhook_url: ${SLACK_WEBHOOK_URL}
    events: [failed, partial]
    enabled: true

  - name: ops-teams
    kind: teams
    config:
      webhook_url: ${TEAMS_WORKFLOW_URL}
    events: [failed, partial, success]

  - name: ops-email
    kind: email
    config:
      host: ${SMTP_HOST}
      port: 587
      username: ${SMTP_USERNAME}
      password: ${SMTP_PASSWORD}
      from: ${SMTP_FROM}
      to: ["${SMTP_TO}"]
      tls: starttls
```

`${VAR}` references are expanded by the CLI/CI process before the request is sent; missing variables fail clearly. `ricochet apply` matches channels by name: new names are created, changed channels (kind, enabled, events, or config — detected by the API's `config_fingerprint`) are updated in place, unchanged ones are skipped, and channels absent from the file are never deleted. Applying a changed webhook URL or SMTP password therefore rotates the stored secret. See [`CONFIG_AS_CODE.md`](CONFIG_AS_CODE.md).

## API

All routes require `Authorization: Bearer <workspace API token>`.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/api/notifications` | List channels: `id`, `name`, `kind`, `events`, `enabled`, `detail`, `config_fingerprint`, timestamps. Secrets are never returned. |
| `POST` | `/api/notifications` | Create a channel (`409` on duplicate name). |
| `PUT` | `/api/notifications/{id}` | Full replacement of a channel. |
| `DELETE` | `/api/notifications/{id}` | Remove a channel (`204`). |
| `POST` | `/api/notifications/{id}/test` | Send a test message. Returns `{"ok": true}` or `{"ok": false, "error": "..."}`; `404` if missing. |
| `GET` | `/api/notifications/deliveries?limit=50` | Recent delivery attempts, newest first: `id`, `channel_id`, `channel_name`, `run_id`, `status`, `error`, `attempted_at`. |

Create/update body:

```json
{
  "name": "ops-slack",
  "kind": "slack",
  "config": { "webhook_url": "https://hooks.slack.com/services/T000/B000/XXXX" },
  "events": ["failed", "partial"],
  "enabled": true
}
```

`kind` is `slack`, `teams`, or `email`. `config` shapes:

- `slack`: `{"webhook_url": "https://hooks.slack.com/services/..."}`
- `teams`: `{"webhook_url": "https://<workflow-host>/..."}`
- `email`: `{"host", "port", "username"?, "password"?, "from", "to", "tls"?}`

Examples:

```bash
export RICOCHET_API_URL=http://127.0.0.1:8080
export RICOCHET_API_TOKEN=rc_...

# Create a Slack channel
curl -sS -X POST "$RICOCHET_API_URL/api/notifications" \
  -H "Authorization: Bearer $RICOCHET_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "ops-slack",
    "kind": "slack",
    "config": {"webhook_url": "https://hooks.slack.com/services/T000/B000/XXXX"},
    "events": ["failed", "partial"],
    "enabled": true
  }'

# List channels (no secrets)
curl -sS "$RICOCHET_API_URL/api/notifications" \
  -H "Authorization: Bearer $RICOCHET_API_TOKEN"

# Send a test message
curl -sS -X POST "$RICOCHET_API_URL/api/notifications/<id>/test" \
  -H "Authorization: Bearer $RICOCHET_API_TOKEN"

# Recent deliveries
curl -sS "$RICOCHET_API_URL/api/notifications/deliveries?limit=50" \
  -H "Authorization: Bearer $RICOCHET_API_TOKEN"

# Replace an email channel
curl -sS -X PUT "$RICOCHET_API_URL/api/notifications/<id>" \
  -H "Authorization: Bearer $RICOCHET_API_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "ops-email",
    "kind": "email",
    "config": {
      "host": "smtp.example.com",
      "port": 587,
      "from": "alerts@example.com",
      "to": ["ops@example.com"],
      "tls": "starttls"
    },
    "events": ["failed", "partial", "success"],
    "enabled": true
  }'

# Delete a channel
curl -sS -X DELETE "$RICOCHET_API_URL/api/notifications/<id>" \
  -H "Authorization: Bearer $RICOCHET_API_TOKEN"
```

## Security and delivery behavior

- Channel configs (webhook URLs and SMTP credentials) are encrypted at rest with `RICOCHET_ENCRYPTION_KEY` and are never returned by the API or printed by `ricochet apply`. Listing returns a SHA-256 `config_fingerprint` instead, which lets config-as-code detect secret changes.
- Notifications are **best effort** with a **10-second timeout** per attempt. Delivery happens after the run is recorded and never changes sync status or run outcome.
- Each attempt is logged in `notification_deliveries` with status (`sent` or `failed`) and any error; the UI shows the last 50. Delivery failures are visible there but do not retry automatically.
- If `RICOCHET_PUBLIC_URL` is set, messages include links back to the run in the Ricochet UI.

## Current limits

- SMTP live delivery is not verified in the automated tests (no external mail server); Slack/Teams payloads are not verified against live workspaces either.
- There is no retry queue: a failed delivery is logged and left in `notification_deliveries`; use **Test** or rerun to try again.
- There is no per-channel rate limiting yet; a burst of runs sends one message per matching run.
- Slack and Teams URLs are validated as URLs but not against provider allowlists beyond what the API enforces; treat them as secrets and rotate by updating/recreating the webhook.
