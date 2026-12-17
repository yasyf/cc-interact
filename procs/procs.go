// Package procs resolves a consumer's window identity. A process spawned
// inside a Claude Code window (hook child, MCP channel server, CLI) descends
// from that claude process; the nearest claude-matching ancestor pid is the
// window id, and 0 marks a process outside any window, as under another
// agent CLI that claude launched.
package procs

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/shirou/gopsutil/v4/process"
)

const maxHops = 32

type lookup func(pid int32) (ppid int32, argv []string, err error)

// Harness identifies the nearest agent window ancestor in the process tree.
type Harness string

const (
	HarnessNone   Harness = ""
	HarnessClaude Harness = "claude-code"
	HarnessPi     Harness = "pi"
)

// Window is the nearest agent window ancestor resolved from process ancestry.
type Window struct {
	PID     int
	Harness Harness
}

var currentWindow = sync.OnceValue(func() Window {
	return FindWindow(os.Getppid())
})

// CurrentWindow returns the nearest agent window ancestor of this process,
// resolved once per process.
func CurrentWindow() Window { return currentWindow() }

// ClaudePID returns the pid of the nearest claude ancestor of this process,
// resolved once per process (ancestry is frozen at spawn). 0 means not inside
// a Claude window — a defined state, not an error.
func ClaudePID() int {
	if w := currentWindow(); w.Harness == HarnessClaude {
		return w.PID
	}
	return 0
}

// LiveClaude reports whether pid exists and its argv still matches claude,
// defeating pid recycling across reboots.
func LiveClaude(pid int) bool {
	return liveProcess(pid, IsClaude)
}

func liveProcess(pid int, match func([]string) bool) bool {
	if pid <= 0 {
		return false
	}
	p, err := process.NewProcess(int32(pid)) //nolint:gosec // G115: OS PIDs are bounded well below int32 max (Linux PID_MAX_LIMIT 2^22, macOS 99999) and pid is already guarded > 0 above.
	if err != nil {
		return false
	}
	argv, err := p.CmdlineSlice()
	if err != nil {
		return false
	}
	return match(argv)
}

func PiPID() int {
	if w := currentWindow(); w.Harness == HarnessPi {
		return w.PID
	}
	return 0
}

func LivePi(pid int) bool {
	return liveProcess(pid, IsPi)
}

func WindowPID() int {
	return currentWindow().PID
}

func LiveWindow(pid int) bool {
	return LivePi(pid) || LiveClaude(pid)
}

// StartTime returns when process pid started, in milliseconds since the epoch,
// so a recycled pid reads as another process.
func StartTime(pid int) (int64, error) {
	p, err := process.NewProcess(int32(pid)) //nolint:gosec // G115: OS PIDs are bounded well below int32 max (Linux PID_MAX_LIMIT 2^22, macOS 99999).
	if err != nil {
		return 0, fmt.Errorf("open pid %d: %w", pid, err)
	}
	start, err := p.CreateTime()
	if err != nil {
		return 0, fmt.Errorf("start time of pid %d: %w", pid, err)
	}
	return start, nil
}

// FindWindow walks the parent chain starting at pid (inclusive) and returns
// the nearest Claude or Pi ancestor; a zero Window when nothing matches or
// another agent CLI comes first.
func FindWindow(pid int) Window {
	return walkWindow(int32(pid), procLookup) //nolint:gosec // G115: OS PIDs are bounded well below int32 max (Linux PID_MAX_LIMIT 2^22, macOS 99999).
}

func walkWindow(pid int32, lk lookup) Window {
	seen := map[int32]bool{}
	for hops := 0; hops < maxHops && pid > 1 && !seen[pid]; hops++ {
		seen[pid] = true
		ppid, argv, err := lk(pid)
		if err != nil {
			return Window{}
		}
		if IsClaude(argv) {
			return Window{PID: int(pid), Harness: HarnessClaude}
		}
		if IsPi(argv) {
			return Window{PID: int(pid), Harness: HarnessPi}
		}
		if isOtherAgentCLI(argv) {
			return Window{}
		}
		pid = ppid
	}
	return Window{}
}

// FindAncestor walks the parent chain starting at pid (inclusive) and returns
// the first pid whose argv satisfies match; 0 when nothing matches or another
// agent CLI comes first.
func FindAncestor(pid int, match func(argv []string) bool) int {
	return int(walk(int32(pid), procLookup, match)) //nolint:gosec // G115: OS PIDs are bounded well below int32 max (Linux PID_MAX_LIMIT 2^22, macOS 99999).
}

func walk(pid int32, lk lookup, match func(argv []string) bool) int32 {
	seen := map[int32]bool{}
	for hops := 0; hops < maxHops && pid > 1 && !seen[pid]; hops++ {
		seen[pid] = true
		ppid, argv, err := lk(pid)
		if err != nil {
			return 0
		}
		if match(argv) {
			return pid
		}
		if isAgentBoundary(argv) {
			return 0
		}
		pid = ppid
	}
	return 0
}

func isAgentBoundary(argv []string) bool {
	return IsClaude(argv) || IsPi(argv) || isOtherAgentCLI(argv)
}

func isOtherAgentCLI(argv []string) bool {
	if len(argv) == 0 {
		return false
	}
	switch filepath.Base(argv[0]) {
	case "agent", "cursor-agent", "grok":
		return true
	}
	return false
}

func procLookup(pid int32) (int32, []string, error) {
	p, err := process.NewProcess(pid)
	if err != nil {
		return 0, nil, fmt.Errorf("open pid %d: %w", pid, err)
	}
	ppid, err := p.Ppid()
	if err != nil {
		return 0, nil, fmt.Errorf("ppid of pid %d: %w", pid, err)
	}
	argv, err := p.CmdlineSlice()
	if err != nil {
		return 0, nil, fmt.Errorf("argv of pid %d: %w", pid, err)
	}
	return ppid, argv, nil
}

// IsClaude reports whether argv is a Claude Code process, so a caller walking
// another process's ancestors with FindAncestor names the window ClaudePID would.
func IsClaude(argv []string) bool {
	if len(argv) == 0 || slices.Contains(argv[1:], "--bg-pty-host") {
		return false
	}
	if strings.HasSuffix(filepath.Dir(argv[0]), "/claude/versions") {
		return true
	}
	name, title, _ := strings.Cut(filepath.Base(argv[0]), " ")
	switch name {
	case "claude":
		return title != "bg-pty-host"
	case "node", "bun":
		if len(argv) > 1 {
			script := filepath.Base(argv[1])
			return script == "claude" || script == "claude.js"
		}
	}
	return false
}

func IsPi(argv []string) bool {
	if len(argv) == 0 {
		return false
	}
	base, _, _ := strings.Cut(strings.TrimSpace(filepath.Base(argv[0])), " ")
	if base == "pi" {
		return true
	}
	switch base {
	case "node", "bun":
		for _, arg := range argv[1:] {
			if strings.HasPrefix(arg, "-") {
				continue
			}
			if filepath.Base(arg) == "pi" || strings.Contains(arg, "pi-coding-agent") {
				return true
			}
			break
		}
	}
	return false
}
