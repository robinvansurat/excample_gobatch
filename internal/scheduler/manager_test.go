package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"excample_gobatch/internal/model"
)

type mockScheduleRepo struct {
	transitions map[string][]string
	started     []string
	succeeded   []string
	failed      []string
}

func (m *mockScheduleRepo) ListSchedules(_ context.Context) ([]model.JobSchedule, error) {
	return nil, nil
}

func (m *mockScheduleRepo) UpdateNextRun(_ context.Context, _ string, _ time.Time) error {
	return nil
}

func (m *mockScheduleRepo) MarkJobStart(_ context.Context, jobName string, _ time.Time) error {
	m.started = append(m.started, jobName)
	return nil
}

func (m *mockScheduleRepo) MarkJobSuccess(_ context.Context, jobName string) error {
	m.succeeded = append(m.succeeded, jobName)
	return nil
}

func (m *mockScheduleRepo) MarkJobFailure(_ context.Context, jobName, errMsg string) error {
	m.failed = append(m.failed, fmt.Sprintf("%s:%s", jobName, errMsg))
	return nil
}

func (m *mockScheduleRepo) ListTransitionTargets(_ context.Context, fromJobName, onResult string) ([]string, error) {
	key := fromJobName + "|" + onResult
	return append([]string(nil), m.transitions[key]...), nil
}

type fakeRunner struct {
	count int
	err   error
}

func (r *fakeRunner) Run(context.Context) error {
	r.count++
	return r.err
}

func TestRunJob_TransitionOnSuccess(t *testing.T) {
	repo := &mockScheduleRepo{
		transitions: map[string][]string{
			"inbound|success":  {"outbound"},
			"outbound|success": {"report"},
		},
	}

	inbound := &fakeRunner{}
	outbound := &fakeRunner{}
	report := &fakeRunner{}

	m := NewManager(
		repo,
		map[string]JobRunner{
			"inbound":  inbound,
			"outbound": outbound,
			"report":   report,
		},
		time.Second,
		time.Second,
		time.Second,
	)

	m.runJob("inbound", inbound)

	if inbound.count != 1 || outbound.count != 1 || report.count != 1 {
		t.Fatalf("run counts inbound=%d outbound=%d report=%d, want 1/1/1", inbound.count, outbound.count, report.count)
	}
	if len(repo.failed) != 0 {
		t.Fatalf("expected no failed status, got %v", repo.failed)
	}
}

func TestRunJob_TransitionOnFailed(t *testing.T) {
	repo := &mockScheduleRepo{
		transitions: map[string][]string{
			"inbound|failed":  {"dead_letter"},
			"inbound|success": {"outbound"},
		},
	}

	inbound := &fakeRunner{err: errors.New("boom")}
	outbound := &fakeRunner{}
	deadLetter := &fakeRunner{}

	m := NewManager(
		repo,
		map[string]JobRunner{
			"inbound":     inbound,
			"outbound":    outbound,
			"dead_letter": deadLetter,
		},
		time.Second,
		time.Second,
		time.Second,
	)

	m.runJob("inbound", inbound)

	if inbound.count != 1 {
		t.Fatalf("inbound count=%d, want 1", inbound.count)
	}
	if outbound.count != 0 {
		t.Fatalf("outbound should not run on failed transition, got=%d", outbound.count)
	}
	if deadLetter.count != 1 {
		t.Fatalf("dead_letter count=%d, want 1", deadLetter.count)
	}
	if len(repo.failed) != 1 || !strings.HasPrefix(repo.failed[0], "inbound:") {
		t.Fatalf("expected one failed record for inbound, got %v", repo.failed)
	}
}

func TestRunJob_TransitionCycleProtection(t *testing.T) {
	repo := &mockScheduleRepo{
		transitions: map[string][]string{
			"A|success": {"B"},
			"B|success": {"A"},
		},
	}

	a := &fakeRunner{}
	b := &fakeRunner{}

	m := NewManager(
		repo,
		map[string]JobRunner{
			"A": a,
			"B": b,
		},
		time.Second,
		time.Second,
		time.Second,
	)

	m.runJob("A", a)

	if a.count != 1 || b.count != 1 {
		t.Fatalf("cycle protection failed, got A=%d B=%d (want 1/1)", a.count, b.count)
	}
}
