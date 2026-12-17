//go:build !windows

package tool

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// callBashSyncWithTC is callBashSync with an explicit ToolContext, for the
// synchronous path exercised with the sweep flag turned on.
func callBashSyncWithTC(t *testing.T, input map[string]any, tc *ToolContext, limit time.Duration) Result {
	t.Helper()
	raw, _ := json.Marshal(input)
	type outcome struct {
		res Result
		err error
	}
	ch := make(chan outcome, 1)
	go func() {
		res, err := NewBash().Call(context.Background(), raw, tc)
		ch <- outcome{res, err}
	}()
	select {
	case o := <-ch:
		if o.err != nil {
			t.Fatalf("Bash: %v", o.err)
		}
		return o.res
	case <-time.After(limit):
		t.Fatalf("Bash did not return within %s", limit)
		return Result{}
	}
}

// TestBashManagedSweepGroupOnExit proves the default-off semantics are
// unchanged and that enabling the flag leaves no process in the command's group
// once a foreground call returns.
func TestBashManagedSweepGroupOnExit(t *testing.T) {
	// Default: a background child outlives the foreground call.
	m := newTestManager(t)
	pidFile := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() { killPids(pidsInFile(pidFile)) })
	res := runTC(t, NewBash(), &ToolContext{Tasks: m}, map[string]any{
		"command": fmt.Sprintf(`sleep 300 & echo $! > %s; echo hi`, pidFile),
	})
	if res.IsError || !strings.Contains(res.Flatten(), "hi") {
		t.Fatalf("default run failed: %q", res.Flatten())
	}
	pids := readPids(t, pidFile)
	if !processAlive(pids[0]) {
		t.Fatalf("background child %d should survive with sweep off", pids[0])
	}

	// Sweep on: the child is gone before Call returns.
	m2 := newTestManager(t)
	pidFile2 := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() { killPids(pidsInFile(pidFile2)) })
	res = runTC(t, NewBash(), &ToolContext{Tasks: m2, SweepGroupOnExit: true}, map[string]any{
		"command": fmt.Sprintf(`sleep 300 & echo $! > %s; echo hi`, pidFile2),
	})
	if res.IsError || !strings.Contains(res.Flatten(), "hi") {
		t.Fatalf("sweep run failed: %q", res.Flatten())
	}
	assertGone(t, readPids(t, pidFile2), 2*time.Second)
}

// TestBashSyncSweepGroupOnExit is the synchronous-path twin: even when
// WaitDelay turns ErrWaitDelay into a successful result, the leftover child is
// swept before the call returns.
func TestBashSyncSweepGroupOnExit(t *testing.T) {
	old := bashWaitDelay
	bashWaitDelay = 200 * time.Millisecond
	t.Cleanup(func() { bashWaitDelay = old })

	// Default: child survives.
	pidFile := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() { killPids(pidsInFile(pidFile)) })
	res := callBashSyncWithTC(t, map[string]any{
		"command": fmt.Sprintf(`sleep 300 & echo $! > %s; echo hi`, pidFile),
	}, &ToolContext{}, 10*time.Second)
	if res.IsError || !strings.Contains(res.Flatten(), "hi") {
		t.Fatalf("default run failed: %q", res.Flatten())
	}
	pids := readPids(t, pidFile)
	if !processAlive(pids[0]) {
		t.Fatalf("background child %d should survive with sweep off", pids[0])
	}

	// Sweep on: child gone by the time Call returns.
	pidFile2 := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() { killPids(pidsInFile(pidFile2)) })
	res = callBashSyncWithTC(t, map[string]any{
		"command": fmt.Sprintf(`sleep 300 & echo $! > %s; echo hi`, pidFile2),
	}, &ToolContext{SweepGroupOnExit: true}, 10*time.Second)
	if res.IsError || !strings.Contains(res.Flatten(), "hi") {
		t.Fatalf("sweep run failed: %q", res.Flatten())
	}
	assertGone(t, readPids(t, pidFile2), 2*time.Second)
}

// TestBashBackgroundSurvivesSweep proves an explicitly backgrounded task's
// leader is not affected while it runs; it is swept only after the leader exits.
func TestBashBackgroundSurvivesSweep(t *testing.T) {
	m := newTestManager(t)
	pidFile := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() { killPids(pidsInFile(pidFile)) })
	tc := &ToolContext{Tasks: m, SweepGroupOnExit: true}
	res := runTC(t, NewBash(), tc, map[string]any{
		"command":           fmt.Sprintf(`echo $$ > %s; sleep 120`, pidFile),
		"run_in_background": true,
	})
	if res.IsError || !strings.Contains(res.Flatten(), "Running in background") {
		t.Fatalf("background launch failed: %q", res.Flatten())
	}
	deadline := time.Now().Add(2 * time.Second)
	var pids []int
	for len(pids) == 0 && time.Now().Before(deadline) {
		pids = pidsInFile(pidFile)
		time.Sleep(20 * time.Millisecond)
	}
	pids = readPids(t, pidFile)
	if !processAlive(pids[0]) {
		t.Fatalf("background leader %d died while task was running", pids[0])
	}
	tasks := m.List()
	if len(tasks) != 1 || tasks[0].Status != TaskRunning {
		t.Fatalf("unexpected task state: %+v", tasks)
	}
	if !m.Kill(tasks[0].ID) {
		t.Fatal("Kill returned false")
	}
	assertGone(t, pids, 2*time.Second)

	// A background task whose leader exits on its own is swept at that point.
	pidFile2 := filepath.Join(t.TempDir(), "pid")
	t.Cleanup(func() { killPids(pidsInFile(pidFile2)) })
	res = runTC(t, NewBash(), tc, map[string]any{
		"command":           fmt.Sprintf(`sleep 300 & echo $! > %s; echo done`, pidFile2),
		"run_in_background": true,
	})
	if res.IsError {
		t.Fatalf("background failed: %q", res.Flatten())
	}
	tasks = m.List()
	var id string
	for _, ti := range tasks {
		if ti.Status.Terminal() {
			continue
		}
		id = ti.ID
	}
	if id == "" {
		t.Fatal("no running background task found")
	}
	waitTerminal(t, m, id)
	assertGone(t, readPids(t, pidFile2), 2*time.Second)
}
