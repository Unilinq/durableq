// Copyright 2026 Unilinq Inc
// SPDX-License-Identifier: Apache-2.0

package durableq

import (
	"context"
	"testing"
	"time"
)

// A queue's or step's own timeout replaces the App's HandlerTimeout for its
// pool; zero or less keeps the App's.
func TestPoolConfigTimeout(t *testing.T) {
	t.Parallel()
	app := newTestApp(t, func(c *Config) { c.HandlerTimeout = 7 * time.Minute })
	for _, c := range []struct {
		own, want time.Duration
	}{
		{0, 7 * time.Minute},
		{-time.Second, 7 * time.Minute},
		{30 * time.Minute, 30 * time.Minute},
		{time.Second, time.Second},
	} {
		if got := app.poolConfig("q", nil, 1, c.own).HandlerTimeout; got != c.want {
			t.Errorf("poolConfig(timeout %s).HandlerTimeout = %s, want %s", c.own, got, c.want)
		}
	}
}

// WithTimeout bounds a queue's handler in place of the App's HandlerTimeout:
// with the App at a minute, a handler that overruns the queue's 30ms is
// declared stuck within seconds.
func TestQueueTimeoutOverridesHandlerTimeout(t *testing.T) {
	t.Parallel()
	app := newTestApp(t, func(c *Config) { c.HandlerTimeout = time.Minute })

	wedge := make(chan struct{})
	q, pool := app.armed(t, "short", func(ctx context.Context, in map[string]any) error {
		<-wedge // ignores cancellation on purpose
		return nil
	}, WithTimeout(30*time.Millisecond), WithPolicy(Policy{MaxAttempts: 1, Schedule: []time.Duration{0}, Jitter: 0}))
	t.Cleanup(func() { close(wedge) })

	if _, err := q.Enqueue(t.Context(), map[string]any{"n": 1}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	pool.TestSignals.Stuck.WaitOrTimeoutAfter(t, 2*time.Second)
}

// StepTimeout bounds only its own step. The wedged step, at 30ms, is cut off
// and dead-lettered; the step before it takes far longer than 30ms and
// succeeds, under the App's HandlerTimeout.
func TestStepTimeoutBoundsOnlyThatStep(t *testing.T) {
	t.Parallel()
	app := newTestApp(t) // HandlerTimeout 5s

	wedge := make(chan struct{})
	job := app.Job("step-timeout").
		Step("slow", func(ctx context.Context, in discoverIn) (crawlIn, error) {
			time.Sleep(300 * time.Millisecond) // durableq:allow-sleep: must outlast, in real time, the 30ms the next step is cut off at (the pool's timeout is a wall-clock timer)
			return crawlIn{URL: in.Site}, nil
		}).
		Step("wedged", func(ctx context.Context, in crawlIn) error {
			<-wedge // ignores cancellation on purpose
			return nil
		}, StepTimeout(30*time.Millisecond), StepPolicy(Policy{MaxAttempts: 1, Schedule: []time.Duration{0}, Jitter: 0}))

	pools := app.startJob(t, job)
	t.Cleanup(func() { close(wedge) })

	exec, err := job.Run(t.Context(), discoverIn{Site: "https://example.test"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	pools["wedged"].TestSignals.Stuck.WaitOrTimeoutAfter(t, 2*time.Second)

	counts := countsByStep(app.waitForExecution(t, exec.ID, 2))
	if c := counts["slow"]; c.Succeeded != 1 || c.DLQ != 0 {
		t.Fatalf("slow: %+v, want 1 succeeded (300ms is within the App's 5s)", c)
	}
	if c := counts["wedged"]; c.DLQ != 1 || c.Succeeded != 0 {
		t.Fatalf("wedged: %+v, want 1 dead-lettered (cut off at its 30ms)", c)
	}
}
