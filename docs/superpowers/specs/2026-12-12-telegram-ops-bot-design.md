# Telegram ops bot (@Hospital_lake_bot): design

Approved by TV4 on 2026-12-12 (conversation). Owner: TV4.

**Why.** Nothing tells the team when the GKE system breaks. On 2026-12-12 a GKE node
upgrade moved MongoDB during a write: one micro-batch never reached MongoDB and only
a log line said so. The operator should learn it on the phone and repair it there.

**Goal.** One Telegram message when a part breaks, one when it works again, and a button
that restarts exactly the broken part.

**Approaches.** (A) Grafana alerting: built in, one-way messages only. (B) a small bot of
our own: buttons and `/status`. TV4 picked B and asked for a restart button instead of a
dashboard link.

## Behaviour

- Message: what broke and since when, what the user sees, whether data is at risk, what to do.
- Buttons: `Khởi động lại` (or `Chạy lại`, `Nạp bù`) and `Tắt báo 1 giờ`. A restart asks for a
  confirmation that is valid for two minutes, then the same message shows the progress.
- A problem must last (3 minutes for services) before it is reported, and be gone for one
  minute before it is closed. There are no reminders.
- `/status` lists every part and offers the buttons of the broken ones.

| Part | Reported when | Button |
|---|---|---|
| Realtime stream | application not RUNNING for 3 min, or Kafka lag and no finished batch for 10 min | restart, resumes from the checkpoint |
| web, hospital-api, trino, grafana, prometheus | no ready replica for 3 min | rolling restart |
| nightly-recompute, live-daily-gold, iceberg-maintenance | last finished run failed | run again |
| MongoDB events | the stream logged `mongo_write=failed` and no backfill succeeded since | backfill from Iceberg |
| Kafka, MinIO, MongoDB, ClickHouse, Iceberg catalog | fewer ready pods than wanted for 3 min | none: they hold data, a person looks first |
| Kubernetes API | not readable for 5 min | none |

## Safety

- Only Telegram user IDs in `TELEGRAM_ALLOWED_USER_IDS` can read or press anything. An unknown
  user gets their own ID back, to hand to the operator.
- One restart per part in 10 minutes. The pod log records who pressed what.
- Its ServiceAccount has no access to Secrets and cannot delete anything. RBAC cannot limit
  *fields*, so a ValidatingAdmissionPolicy lets it change only the restart annotation of a
  Deployment or SparkApplication, and create only Jobs equal to the template of their CronJob.
- The token lives in the Secret `ops-bot-telegram`, never in Git or in a log.

## Limits

The bot runs inside the cluster: when the whole cluster is down it is silent. It does not
watch free disk space. Long polling, no public webhook.
