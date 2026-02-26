package scheduler

import (
	"context"
	"log"
	"sync"
	"time"

	"excample_gobatch/internal/model"
	"github.com/robfig/cron/v3"
)

// JobRunner is implemented by each batch module.
type JobRunner interface {
	Run(context.Context) error
}

type scheduleRepo interface {
	ListSchedules(ctx context.Context) ([]model.JobSchedule, error)
	UpdateNextRun(ctx context.Context, jobName string, nextRun time.Time) error
	MarkJobStart(ctx context.Context, jobName string, startedAt time.Time) error
	MarkJobSuccess(ctx context.Context, jobName string) error
	MarkJobFailure(ctx context.Context, jobName, errMsg string) error
	ListTransitionTargets(ctx context.Context, fromJobName, onResult string) ([]string, error)
}

type Manager struct {
	repo         scheduleRepo
	cron         *cron.Cron
	pollInterval time.Duration
	runTimeout   time.Duration
	dbTimeout    time.Duration

	mu      sync.Mutex
	jobs    map[string]JobRunner
	entries map[string]cron.EntryID
	specs   map[string]string
	running map[string]bool
}

const maxTransitionDepth = 12

func NewManager(
	repo scheduleRepo,
	jobs map[string]JobRunner,
	pollInterval time.Duration,
	runTimeout time.Duration,
	dbTimeout time.Duration,
) *Manager {
	if pollInterval <= 0 {
		pollInterval = 15 * time.Second
	}
	if runTimeout <= 0 {
		runTimeout = 10 * time.Minute
	}
	if dbTimeout <= 0 {
		dbTimeout = 10 * time.Second
	}

	return &Manager{
		repo: repo,
		cron: cron.New(
			cron.WithParser(
				cron.NewParser(
					cron.SecondOptional |
						cron.Minute |
						cron.Hour |
						cron.Dom |
						cron.Month |
						cron.Dow |
						cron.Descriptor,
				),
			),
		),
		pollInterval: pollInterval,
		runTimeout:   runTimeout,
		dbTimeout:    dbTimeout,
		jobs:         jobs,
		entries:      make(map[string]cron.EntryID),
		specs:        make(map[string]string),
		running:      make(map[string]bool),
	}
}

func (m *Manager) Start(ctx context.Context) {
	m.cron.Start()
	defer func() {
		stopCtx := m.cron.Stop()
		<-stopCtx.Done()
	}()

	if err := m.reconcile(ctx); err != nil {
		log.Printf("[scheduler] initial reconcile failed: %v\n", err)
	}

	ticker := time.NewTicker(m.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Println("[scheduler] shutdown requested")
			return
		case <-ticker.C:
			if err := m.reconcile(ctx); err != nil {
				log.Printf("[scheduler] reconcile failed: %v\n", err)
			}
		}
	}
}

func (m *Manager) reconcile(ctx context.Context) error {
	schedules, err := m.repo.ListSchedules(ctx)
	if err != nil {
		return err
	}

	seen := make(map[string]struct{}, len(schedules))

	for _, s := range schedules {
		seen[s.JobName] = struct{}{}

		runner, known := m.jobs[s.JobName]
		if !known {
			log.Printf("[scheduler] unknown job_name=%s in job_schedules, skipping\n", s.JobName)
			m.removeJob(s.JobName)
			continue
		}

		if !s.Enabled {
			m.removeJob(s.JobName)
			continue
		}

		currentSpec, exists := m.getSpec(s.JobName)
		if exists && currentSpec == s.CronSpec {
			continue
		}

		if exists {
			m.removeJob(s.JobName)
		}

		jobName := s.JobName
		runnerCopy := runner
		id, err := m.cron.AddFunc(s.CronSpec, func() {
			m.runJob(jobName, runnerCopy)
		})
		if err != nil {
			log.Printf("[scheduler] invalid cron for job=%s spec=%s err=%v\n", s.JobName, s.CronSpec, err)
			continue
		}

		m.mu.Lock()
		m.entries[s.JobName] = id
		m.specs[s.JobName] = s.CronSpec
		m.mu.Unlock()

		next := m.cron.Entry(id).Next
		if !next.IsZero() {
			m.updateNextRun(s.JobName, next)
		}

		log.Printf("[scheduler] job=%s scheduled spec=%s\n", s.JobName, s.CronSpec)
	}

	m.mu.Lock()
	jobNames := make([]string, 0, len(m.entries))
	for name := range m.entries {
		jobNames = append(jobNames, name)
	}
	m.mu.Unlock()

	for _, name := range jobNames {
		if _, ok := seen[name]; !ok {
			m.removeJob(name)
		}
	}

	return nil
}

func (m *Manager) runJob(jobName string, runner JobRunner) {
	m.runJobWithTransitions(jobName, runner, map[string]int{}, 0)
}

func (m *Manager) runJobWithTransitions(jobName string, runner JobRunner, chain map[string]int, depth int) {
	if depth > maxTransitionDepth {
		log.Printf("[scheduler] transition depth exceeded for job=%s depth=%d\n", jobName, depth)
		return
	}

	if chain[jobName] > 0 {
		log.Printf("[scheduler] transition cycle detected at job=%s, skipping\n", jobName)
		return
	}
	chain[jobName]++
	defer func() {
		chain[jobName]--
		if chain[jobName] <= 0 {
			delete(chain, jobName)
		}
	}()

	m.mu.Lock()
	if m.running[jobName] {
		m.mu.Unlock()
		log.Printf("[scheduler] job=%s is still running, skip overlapping trigger\n", jobName)
		return
	}
	m.running[jobName] = true
	entryID := m.entries[jobName]
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.running[jobName] = false
		m.mu.Unlock()
	}()

	startedAt := time.Now().UTC()
	m.withDBTimeout(func(ctx context.Context) {
		if err := m.repo.MarkJobStart(ctx, jobName, startedAt); err != nil {
			log.Printf("[scheduler] mark start failed job=%s err=%v\n", jobName, err)
		}
	})

	runCtx, cancel := context.WithTimeout(context.Background(), m.runTimeout)
	err := runner.Run(runCtx)
	cancel()

	result := "success"
	if err != nil {
		result = "failed"
		errMsg := err.Error()
		m.withDBTimeout(func(ctx context.Context) {
			if updateErr := m.repo.MarkJobFailure(ctx, jobName, errMsg); updateErr != nil {
				log.Printf("[scheduler] mark failure failed job=%s err=%v\n", jobName, updateErr)
			}
		})
		log.Printf("[scheduler] job=%s failed err=%v\n", jobName, err)
	} else {
		m.withDBTimeout(func(ctx context.Context) {
			if updateErr := m.repo.MarkJobSuccess(ctx, jobName); updateErr != nil {
				log.Printf("[scheduler] mark success failed job=%s err=%v\n", jobName, updateErr)
			}
		})
		log.Printf("[scheduler] job=%s success\n", jobName)
	}

	next := m.cron.Entry(entryID).Next
	if !next.IsZero() {
		m.updateNextRun(jobName, next)
	}

	m.triggerTransitions(jobName, result, depth, chain)
}

func (m *Manager) triggerTransitions(jobName, result string, depth int, chain map[string]int) {
	ctx, cancel := context.WithTimeout(context.Background(), m.dbTimeout)
	defer cancel()

	targets, err := m.repo.ListTransitionTargets(ctx, jobName, result)
	if err != nil {
		log.Printf("[scheduler] load transitions failed from=%s result=%s err=%v\n", jobName, result, err)
		return
	}
	if len(targets) == 0 {
		return
	}

	for _, target := range targets {
		targetRunner, ok := m.jobs[target]
		if !ok {
			log.Printf("[scheduler] transition target job=%s is not registered, skipping\n", target)
			continue
		}

		log.Printf("[scheduler] transition from=%s result=%s -> to=%s\n", jobName, result, target)
		m.runJobWithTransitions(target, targetRunner, cloneChain(chain), depth+1)
	}
}

func cloneChain(src map[string]int) map[string]int {
	dst := make(map[string]int, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func (m *Manager) updateNextRun(jobName string, next time.Time) {
	m.withDBTimeout(func(ctx context.Context) {
		if err := m.repo.UpdateNextRun(ctx, jobName, next.UTC()); err != nil {
			log.Printf("[scheduler] update next_run_at failed job=%s err=%v\n", jobName, err)
		}
	})
}

func (m *Manager) withDBTimeout(fn func(context.Context)) {
	ctx, cancel := context.WithTimeout(context.Background(), m.dbTimeout)
	defer cancel()
	fn(ctx)
}

func (m *Manager) removeJob(jobName string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	id, ok := m.entries[jobName]
	if !ok {
		return
	}

	m.cron.Remove(id)
	delete(m.entries, jobName)
	delete(m.specs, jobName)
	delete(m.running, jobName)

	log.Printf("[scheduler] job=%s unscheduled\n", jobName)
}

func (m *Manager) getSpec(jobName string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	spec, ok := m.specs[jobName]
	return spec, ok
}
