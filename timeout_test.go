// Copyright 2026 Unilinq Inc
// SPDX-License-Identifier: Apache-2.0

package durableq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/unilinq/durableq/storage"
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

// Wiring a job does not reset a timeout given to a step's queue directly: a
// step without StepTimeout leaves the queue's WithTimeout in place (the job
// does not pass a zero over it).
func TestWireKeepsQueueTimeoutOfStepWithoutStepTimeout(t *testing.T) {
	t.Parallel()
	app := newTestApp(t, func(c *Config) { c.HandlerTimeout = time.Minute })
	job := app.Job("keep").
		Step("first", func(ctx context.Context, in discoverIn) error { return nil })
	q := app.Queue(StepQueue("keep", "first"), WithTimeout(30*time.Millisecond))
	if err := job.wire(); err != nil {
		t.Fatalf("wire: %v", err)
	}
	q.mu.Lock()
	got := q.timeout
	q.mu.Unlock()
	if got != 30*time.Millisecond {
		t.Fatalf("queue timeout after wire = %s, want the 30ms given to the queue", got)
	}
}

// StepTimeout bounds a streaming step, given either inside Stream or to Step,
// with the App's HandlerTimeout at a minute. The step is cut off at 30ms;
// what it flushed before stays, and a commit after the cut is fenced.
func TestStepTimeoutBoundsAStreamingStep(t *testing.T) {
	for _, inStream := range []bool{true, false} {
		name := "given to Step"
		if inStream {
			name = "given inside Stream"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			streamStepTimeout(t, inStream)
		})
	}
}

func streamStepTimeout(t *testing.T, inStream bool) {
	t.Helper()
	app := newTestApp(t, func(c *Config) { c.HandlerTimeout = time.Minute })

	wedge := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(wedge) }) }
	t.Cleanup(release) // runs before the app stops, so shutdown never waits on the wedge

	result := make(chan error, 1)
	var attempts atomic.Int64
	handler := func(ctx context.Context, in discoverIn, out Out[crawlIn]) error {
		if attempts.Add(1) > 1 {
			return nil
		}
		if err := out.Add(crawlIn{URL: "before-timeout"}); err != nil {
			return err
		}
		if err := out.Flush(); err != nil {
			return err
		}
		<-wedge // ignores cancellation on purpose
		err := out.Add(crawlIn{URL: "after-timeout"})
		if err == nil {
			err = out.Flush()
		}
		result <- err
		return err
	}
	// The retry waits an hour on the frozen test clock, so no second attempt
	// claims the item and hides the fencing.
	policy := StepPolicy(Policy{MaxAttempts: 5, Schedule: []time.Duration{time.Hour}, Jitter: 0})
	timeout := StepTimeout(30 * time.Millisecond)
	job := app.Job("stream-timeout")
	if inStream {
		job = job.Step("discover", Stream(handler, timeout, policy))
	} else {
		job = job.Step("discover", Stream(handler), timeout, policy)
	}
	job = job.Step("crawl", noop, After("discover"))

	pools := app.startJob(t, job)
	exec, err := job.Run(t.Context(), discoverIn{Site: "s"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	pools["discover"].TestSignals.Stuck.WaitOrTimeoutAfter(t, 2*time.Second)
	pools["discover"].TestSignals.Retried.WaitOrTimeout(t)

	release()
	var flushErr error
	select {
	case flushErr = <-result:
	case <-time.After(10 * time.Second):
		t.Fatalf("the abandoned handler never finished its commit")
	}
	if !errors.Is(flushErr, storage.ErrLeaseLost) {
		t.Fatalf("commit after the step's timeout: got %v, want an error wrapping storage.ErrLeaseLost", flushErr)
	}
	requireURLs(t, payloadURLs(t, app.itemsOf(t, exec.ID, "crawl")),
		[]string{"before-timeout"}, "successor items (flushed before the cut stay; the late commit inserts nothing)")
}
