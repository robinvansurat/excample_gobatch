# GoBatch

Batch service in Go with 2 modules:

- `inbound`: read MongoDB `batch_demo.inbound_items`, then upsert to PostgreSQL `public.outbound_items`
- `outbound`: calculate `(processed_amount - original_amount)` average from `public.outbound_items` and display via logs

Scheduling is driven by PostgreSQL table `public.job_schedules` and reloaded at runtime (no app restart required).
Workflow transitions are driven by `public.job_schedule_transitions`.

## Project Structure

```text
.
├── cmd/gobatch/main.go
├── db/schema.sql
├── internal
│   ├── config
│   ├── database
│   ├── jobs
│   ├── model
│   ├── repository
│   └── scheduler
├── .env.example
├── go.mod
└── README.md
```

## Prerequisites

- Go 1.22+
- MongoDB
- PostgreSQL

## Setup

1. Create tables:

```bash
psql "$POSTGRES_URL" -f db/schema.sql
```

2. Create env file:

```bash
cp .env.example .env
```

3. Create `.env` with your values (app auto-loads `.env` on startup).
`POSTGRES_URL` must include a database name, for example:

```bash
POSTGRES_URL=postgres://postgres:postgres@localhost:5432/batch_demo?sslmode=disable
```

Optional: export variables in your shell if you want:

```bash
set -a
source .env
set +a
```

4. Run app:

```bash
go run ./cmd/gobatch
```

## Unit Test

Run all tests:

```bash
go test ./...
```

## Runtime Behavior

- Scheduler polls `job_schedules` every `SCHEDULER_POLL_INTERVAL` (default `15s`)
- If you change `cron_spec` or `enabled` in DB, the in-memory cron schedule is updated automatically
- After each job finishes (`success` or `failed`), app checks `job_schedule_transitions` and triggers next job(s)
- App writes job metadata to `job_schedules`:
  - `running`
  - `next_run_at`
  - `last_run_at`
  - `last_status`
  - `last_error`

## Job Names

Use these exact `job_name` values in `job_schedules`:

- `inbound`
- `outbound`

## Transition Rules

Use table `public.job_schedule_transitions`:

- `from_job_name`: source job
- `on_result`: `success` or `failed`
- `to_job_name`: next job to run immediately
- `enabled`: turn transition on/off without restart

Example:

```sql
INSERT INTO public.job_schedule_transitions (from_job_name, on_result, to_job_name, enabled)
VALUES ('inbound', 'success', 'outbound', true)
ON CONFLICT (from_job_name, on_result, to_job_name)
DO UPDATE SET
  enabled = EXCLUDED.enabled,
  updated_at = now();
```

## Example MongoDB Document

```json
{
  "_id": {"$oid": "699c20e8fe6856eb346ba217"},
  "customer_name": "Tyrell Corp",
  "amount": 320.4,
  "inbound_done": true,
  "outbound_done": true,
  "processed": true,
  "processed_amount": 358.848,
  "inbound_at": {"$date": "2026-02-23T08:02:00.000Z"},
  "created_at": {"$date": "2026-02-23T07:52:00.000Z"},
  "processed_at": {"$date": "2026-02-23T09:57:21.031Z"}
}
```

## Notes

- `source_id` in PostgreSQL is mapped from Mongo `_id` (hex string)
- Upsert is used on `source_id`, so repeated `inbound` runs are safe
- `outbound` average uses all rows currently in `public.outbound_items`
