package tool

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// TestCommandSetupRunsAndCanRewriteEnv proves the hook is invoked once before
// Start and that an Env rewrite it makes reaches the child process.
func TestCommandSetupRunsAndCanRewriteEnv(t *testing.T) {
	var calls int32
	tc := &ToolContext{CommandSetup: func(cmd *exec.Cmd) error {
		atomic.AddInt32(&calls, 1)
		cmd.Env = append(cmd.Env, "HOOK_MARK=from-hook")
		return nil
	}}
	raw, _ := json.Marshal(map[string]any{"command": "echo mark=$HOOK_MARK"})
	res, err := NewBash().Call(context.Background(), raw, tc)
	if err != nil {
		t.Fatalf("bash: %v", err)
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("hook called %d times, want 1", got)
	}
	if out := res.Flatten(); !strings.Contains(out, "mark=from-hook") {
		t.Fatalf("hook env rewrite not visible to child: %q", out)
	}
}

// TestCommandSetupErrorFailsClosed proves a hook error fails the call instead of
// silently running the command without the hook.
func TestCommandSetupErrorFailsClosed(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "should-not-exist")
	boom := errors.New("boundary unavailable")
	tc := &ToolContext{CommandSetup: func(*exec.Cmd) error { return boom }}
	raw, _ := json.Marshal(map[string]any{"command": "touch " + marker})
	res, err := NewBash().Call(context.Background(), raw, tc)
	if err != nil {
		t.Fatalf("bash: %v", err)
	}
	if !res.IsError || !strings.Contains(res.Flatten(), boom.Error()) {
		t.Fatalf("hook error not surfaced: isErr=%v out=%q", res.IsError, res.Flatten())
	}
	if _, statErr := os.Stat(marker); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("command ran despite hook error (stat err=%v)", statErr)
	}
}

// TestSpawnSpecCommandSetupRuns proves the background-task path carries the hook
// through SpawnSpec and fails closed on its error.
func TestSpawnSpecCommandSetupRuns(t *testing.T) {
	m, err := NewManager("command_setup_test")
	if err != nil {
		t.Fatal(err)
	}
	defer m.Cleanup()

	var calls int32
	spec := SpawnSpec{
		Command: "echo spec=$SPEC_MARK",
		CommandSetup: func(cmd *exec.Cmd) error {
			atomic.AddInt32(&calls, 1)
			cmd.Env = append(cmd.Env, "SPEC_MARK=from-spec")
			return nil
		},
	}
	task, err := m.Spawn(spec)
	if err != nil {
		t.Fatalf("spawn: %v", err)
	}
	waitTerminal(t, m, task.ID)
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("hook called %d times, want 1", got)
	}
	out, _ := m.Output(task.ID, 0)
	if !strings.Contains(out, "spec=from-spec") {
		t.Fatalf("SpawnSpec hook env not visible: %q", out)
	}

	bad := SpawnSpec{Command: "echo nope", CommandSetup: func(*exec.Cmd) error { return errors.New("blocked") }}
	if _, err := m.Spawn(bad); err == nil {
		t.Fatal("Spawn succeeded despite hook error")
	}
}
