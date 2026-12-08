package procs

import (
	"fmt"
	"os"
	"testing"
)

type fakeProc struct {
	ppid int32
	argv []string
}

func fakeLookup(table map[int32]fakeProc) lookup {
	return func(pid int32) (int32, []string, error) {
		p, ok := table[pid]
		if !ok {
			return 0, nil, fmt.Errorf("no such pid %d", pid)
		}
		return p.ppid, p.argv, nil
	}
}

func TestWalk(t *testing.T) {
	cases := []struct {
		name  string
		table map[int32]fakeProc
		start int32
		want  int32
	}{
		{
			name: "direct claude parent",
			table: map[int32]fakeProc{
				200: {ppid: 1, argv: []string{"/usr/local/bin/claude", "--resume"}},
			},
			start: 200,
			want:  200,
		},
		{
			name: "claude two shells up",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/fish"}},
				300: {ppid: 400, argv: []string{"/bin/zsh", "-c", "cc-tool watch"}},
				400: {ppid: 1, argv: []string{"claude"}},
			},
			start: 200,
			want:  400,
		},
		{
			name: "node shim",
			table: map[int32]fakeProc{
				200: {ppid: 1, argv: []string{"/usr/local/bin/node", "/usr/local/lib/node_modules/@anthropic-ai/claude-code/bin/claude"}},
			},
			start: 200,
			want:  200,
		},
		{
			name: "bun shim",
			table: map[int32]fakeProc{
				200: {ppid: 1, argv: []string{"/opt/homebrew/bin/bun", "/Users/me/.bun/install/global/node_modules/.bin/claude.js"}},
			},
			start: 200,
			want:  200,
		},
		{
			name: "bg session process title",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/Users/me/.local/bin/cc-slack", "channel"}},
				300: {ppid: 400, argv: []string{"claude bg-spare", "--bg-spare", "/tmp/cc-daemon-501/c25ff9d8/spare/3c9d2102.claim.sock"}},
				400: {ppid: 500, argv: []string{"claude bg-pty-host"}},
				500: {ppid: 1, argv: []string{"/Users/me/.local/bin/claude", "daemon", "run"}},
			},
			start: 200,
			want:  300,
		},
		{
			name: "bg session on a versioned binary under a pty host",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/Users/me/.local/bin/cc-slack", "mcp"}},
				300: {ppid: 400, argv: []string{"/Users/me/.local/share/claude/versions/2.1.335", "--session-id", "56e1c71f"}},
				400: {ppid: 1, argv: []string{"/Users/me/.local/share/claude/ClaudeCode.app/Contents/MacOS/claude", "--bg-pty-host", "/tmp/cc-daemon-501/c25ff9d8/pty/56e1c71f.sock", "--", "/Users/me/.local/share/claude/versions/2.1.335"}},
			},
			start: 200,
			want:  300,
		},
		{
			name: "pty host is never a window",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/zsh", "-c", "cc-tool watch"}},
				300: {ppid: 1, argv: []string{"/Users/me/.local/share/claude/ClaudeCode.app/Contents/MacOS/claude", "--bg-pty-host", "/tmp/cc-daemon-501/c25ff9d8/pty/56e1c71f.sock"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "pty host process title is never a window",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/zsh", "-c", "cc-tool watch"}},
				300: {ppid: 1, argv: []string{"claude bg-pty-host"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "versioned binary of another tool does not match",
			table: map[int32]fakeProc{
				200: {ppid: 1, argv: []string{"/Users/me/.local/share/mise/versions/1.2.3"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "claude hook path does not match",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/bash", "/Users/me/.claude/hooks/foo.sh"}},
				300: {ppid: 1, argv: []string{"/bin/fish"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "no claude ancestor",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/fish"}},
				300: {ppid: 1, argv: []string{"/usr/bin/login"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "lookup error mid-walk",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/fish"}},
				400: {ppid: 1, argv: []string{"claude"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "ppid cycle",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/fish"}},
				300: {ppid: 200, argv: []string{"/bin/zsh"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "nested claude nearest wins",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/fish"}},
				300: {ppid: 400, argv: []string{"claude", "--resume"}},
				400: {ppid: 500, argv: []string{"/bin/zsh"}},
				500: {ppid: 1, argv: []string{"claude"}},
			},
			start: 200,
			want:  300,
		},
		{
			name: "agent cli a claude session launched is outside its window",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/opt/homebrew/bin/cc-present", "session-record"}},
				300: {ppid: 400, argv: []string{"/bin/bash", "/Users/me/.claude/plugins/cache/cc-present/hooks/session-start.sh"}},
				400: {ppid: 500, argv: []string{"/Users/me/.grok/runtime/abc/node/bin/node", "--use-system-ca", "--require", "/Users/me/.grok/host.js"}},
				500: {ppid: 600, argv: []string{"agent", "--prompt-file", "/Users/me/prompt.md", "-m", "gemini-4-neon"}},
				600: {ppid: 700, argv: []string{"/opt/homebrew/bin/zsh", "-c", "agent --prompt-file /Users/me/prompt.md"}},
				700: {ppid: 1, argv: []string{"claude", "--allow-dangerously-skip-permissions"}},
			},
			start: 200,
			want:  0,
		},
		{
			name: "cursor-agent cli under claude is outside its window",
			table: map[int32]fakeProc{
				200: {ppid: 300, argv: []string{"/bin/sh", "-c", "cc-tool session-record"}},
				300: {ppid: 400, argv: []string{"/Users/me/.local/bin/cursor-agent", "-p", "fix it"}},
				400: {ppid: 1, argv: []string{"claude"}},
			},
			start: 200,
			want:  0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := walk(tc.start, fakeLookup(tc.table), IsClaude); got != tc.want {
				t.Errorf("walk(%d) = %d, want %d", tc.start, got, tc.want)
			}
		})
	}
}

func TestProcLookupRealOS(t *testing.T) {
	ppid, argv, err := procLookup(int32(os.Getpid())) //nolint:gosec // G115: os.Getpid() returns this process's PID, bounded well below int32 max.
	if err != nil {
		t.Fatalf("procLookup(%d): %v", os.Getpid(), err)
	}
	if want := int32(os.Getppid()); ppid != want { //nolint:gosec // G115: os.Getppid() returns the parent PID, bounded well below int32 max.
		t.Errorf("ppid = %d, want %d", ppid, want)
	}
	if len(argv) == 0 {
		t.Error("argv is empty, want test binary argv")
	}
}
