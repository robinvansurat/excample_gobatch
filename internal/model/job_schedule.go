package model

import "time"

// JobSchedule mirrors public.job_schedules.
type JobSchedule struct {
	ID        int64
	JobName   string
	CronSpec  string
	Enabled   bool
	CreatedAt time.Time
	UpdatedAt time.Time
	NextRunAt time.Time
	Running   bool

	LastRunAt  *time.Time
	LastStatus *string
	LastError  *string
}
