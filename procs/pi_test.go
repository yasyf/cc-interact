package procs

import "testing"

func TestIsPi(t *testing.T) {
	tests := []struct {
		name string
		argv []string
		want bool
	}{
		{"empty", nil, false},
		{"direct pi", []string{"pi"}, true},
		{"padded process title", []string{"pi    "}, true},
		{"homebrew pi", []string{"/opt/homebrew/bin/pi", "--mode", "rpc"}, true},
		{"node pi-coding-agent", []string{"node", "/opt/homebrew/lib/node_modules/@mariozechner/pi-coding-agent/dist/cli.js"}, true},
		{"node flags before pi", []string{"/usr/local/bin/node", "--no-warnings", "/usr/local/bin/pi"}, true},
		{"bun pi", []string{"bun", "/Users/dev/bin/pi", "-p", "hi"}, true},
		{"node other script", []string{"node", "/tmp/server.js"}, false},
		{"claude binary", []string{"claude"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsPi(tt.argv); got != tt.want {
				t.Fatalf("IsPi(%v) = %v, want %v", tt.argv, got, tt.want)
			}
		})
	}
}

func TestWalkPiAndClaudeIsolation(t *testing.T) {
	tree := map[int32]struct {
		ppid int32
		argv []string
	}{
		400: {300, []string{"cc-present", "channel", "--no-tools"}},
		300: {200, []string{"/opt/homebrew/bin/pi", "--mode", "rpc"}},
		200: {100, []string{"/usr/local/bin/claude"}},
		100: {1, []string{"/bin/zsh"}},
	}
	lk := func(pid int32) (int32, []string, error) {
		node := tree[pid]
		return node.ppid, node.argv, nil
	}
	if got := walk(400, lk, IsPi); got != 300 {
		t.Fatalf("walk(IsPi) = %d, want 300", got)
	}
	if got := walk(400, lk, IsClaude); got != 0 {
		t.Fatalf("walk(IsClaude) under pi = %d, want 0", got)
	}
}
