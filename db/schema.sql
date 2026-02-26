CREATE TABLE IF NOT EXISTS public.outbound_items (
  id bigserial PRIMARY KEY,
  source_id text NOT NULL UNIQUE,
  customer_name text NOT NULL,
  original_amount numeric(12,2) NOT NULL,
  processed_amount numeric(12,2) NOT NULL,
  processed_at timestamptz(6) NOT NULL,
  created_at timestamptz(6) NOT NULL DEFAULT now(),
  updated_at timestamptz(6) NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.job_schedules (
  id bigserial PRIMARY KEY,
  job_name text NOT NULL UNIQUE,
  cron_spec text NOT NULL,
  enabled bool NOT NULL DEFAULT true,
  created_at timestamptz(6) NOT NULL DEFAULT now(),
  updated_at timestamptz(6) NOT NULL DEFAULT now(),
  next_run_at timestamptz(6) NOT NULL DEFAULT now(),
  running bool NOT NULL DEFAULT false,
  last_run_at timestamptz(6),
  last_status text,
  last_error text,
  CHECK (last_status IS NULL OR last_status IN ('success', 'failed'))
);

CREATE TABLE IF NOT EXISTS public.job_schedule_transitions (
  id bigserial PRIMARY KEY,
  from_job_name text NOT NULL,
  on_result text NOT NULL,
  to_job_name text NOT NULL,
  enabled bool NOT NULL DEFAULT true,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT chk_job_schedule_transitions_result
    CHECK (on_result IN ('success', 'failed')),
  CONSTRAINT uq_job_schedule_transitions
    UNIQUE (from_job_name, on_result, to_job_name)
);

CREATE INDEX IF NOT EXISTS idx_job_schedule_transitions_from_result
  ON public.job_schedule_transitions (from_job_name, on_result, enabled);

-- Example schedules (5-field cron: minute hour day month weekday)
INSERT INTO public.job_schedules (job_name, cron_spec, enabled)
VALUES
  ('inbound', '*/1 * * * *', true),
  ('outbound', '*/2 * * * *', true)
ON CONFLICT (job_name)
DO UPDATE SET
  cron_spec = EXCLUDED.cron_spec,
  enabled = EXCLUDED.enabled,
  updated_at = now();

-- Example transition: after inbound success, run outbound immediately.
INSERT INTO public.job_schedule_transitions (from_job_name, on_result, to_job_name, enabled)
VALUES ('inbound', 'success', 'outbound', true)
ON CONFLICT (from_job_name, on_result, to_job_name)
DO UPDATE SET
  enabled = EXCLUDED.enabled,
  updated_at = now();
