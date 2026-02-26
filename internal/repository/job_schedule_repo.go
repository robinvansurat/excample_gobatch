package repository

import (
	"context"
	"fmt"
	"time"

	"excample_gobatch/internal/model"
	"github.com/jackc/pgx/v5/pgxpool"
)

type JobScheduleRepository struct {
	pool *pgxpool.Pool
}

func NewJobScheduleRepository(pool *pgxpool.Pool) *JobScheduleRepository {
	return &JobScheduleRepository{pool: pool}
}

func (r *JobScheduleRepository) ListSchedules(ctx context.Context) ([]model.JobSchedule, error) {
	const q = `
SELECT
	id,
	job_name,
	cron_spec,
	enabled,
	created_at,
	updated_at,
	next_run_at,
	running,
	last_run_at,
	last_status,
	last_error
FROM public.job_schedules
ORDER BY id;`

	rows, err := r.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("query job schedules: %w", err)
	}
	defer rows.Close()

	jobs := make([]model.JobSchedule, 0)
	for rows.Next() {
		var j model.JobSchedule
		if err := rows.Scan(
			&j.ID,
			&j.JobName,
			&j.CronSpec,
			&j.Enabled,
			&j.CreatedAt,
			&j.UpdatedAt,
			&j.NextRunAt,
			&j.Running,
			&j.LastRunAt,
			&j.LastStatus,
			&j.LastError,
		); err != nil {
			return nil, fmt.Errorf("scan job schedule: %w", err)
		}
		jobs = append(jobs, j)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate job schedules: %w", err)
	}

	return jobs, nil
}

func (r *JobScheduleRepository) UpdateNextRun(ctx context.Context, jobName string, nextRun time.Time) error {
	const q = `
UPDATE public.job_schedules
SET next_run_at = $2,
	updated_at = NOW()
WHERE job_name = $1;`

	if _, err := r.pool.Exec(ctx, q, jobName, nextRun); err != nil {
		return fmt.Errorf("update next run for %s: %w", jobName, err)
	}
	return nil
}

func (r *JobScheduleRepository) MarkJobStart(ctx context.Context, jobName string, startedAt time.Time) error {
	const q = `
UPDATE public.job_schedules
SET running = true,
	last_run_at = $2,
	last_error = NULL,
	updated_at = NOW()
WHERE job_name = $1;`

	if _, err := r.pool.Exec(ctx, q, jobName, startedAt); err != nil {
		return fmt.Errorf("mark job start for %s: %w", jobName, err)
	}
	return nil
}

func (r *JobScheduleRepository) MarkJobSuccess(ctx context.Context, jobName string) error {
	const q = `
UPDATE public.job_schedules
SET running = false,
	last_status = 'success',
	last_error = NULL,
	updated_at = NOW()
WHERE job_name = $1;`

	if _, err := r.pool.Exec(ctx, q, jobName); err != nil {
		return fmt.Errorf("mark job success for %s: %w", jobName, err)
	}
	return nil
}

func (r *JobScheduleRepository) MarkJobFailure(ctx context.Context, jobName, errMsg string) error {
	const q = `
UPDATE public.job_schedules
SET running = false,
	last_status = 'failed',
	last_error = $2,
	updated_at = NOW()
WHERE job_name = $1;`

	if _, err := r.pool.Exec(ctx, q, jobName, errMsg); err != nil {
		return fmt.Errorf("mark job failure for %s: %w", jobName, err)
	}
	return nil
}

func (r *JobScheduleRepository) ListTransitionTargets(ctx context.Context, fromJobName, onResult string) ([]string, error) {
	const q = `
SELECT to_job_name
FROM public.job_schedule_transitions
WHERE from_job_name = $1
  AND on_result = $2
  AND enabled = true
ORDER BY id;`

	rows, err := r.pool.Query(ctx, q, fromJobName, onResult)
	if err != nil {
		return nil, fmt.Errorf("query transition targets from=%s on_result=%s: %w", fromJobName, onResult, err)
	}
	defer rows.Close()

	targets := make([]string, 0)
	for rows.Next() {
		var target string
		if err := rows.Scan(&target); err != nil {
			return nil, fmt.Errorf("scan transition target: %w", err)
		}
		targets = append(targets, target)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate transition targets: %w", err)
	}

	return targets, nil
}
