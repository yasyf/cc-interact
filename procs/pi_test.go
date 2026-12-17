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
	type node struct {
		ppid int32
		argv []string
	}
	tests := []struct {
		name       string
		tree       map[int32]node
		start      int32
		wantClaude int32
		wantPi     int32
		wantWindow Window
	}{
		{
			name: "pi under claude",
			tree: map[int32]node{
				400: {300, []string{"cc-present", "channel", "--no-tools"}},
				300: {200, []string{"/opt/homebrew/bin/pi", "--mode", "rpc"}},
				200: {100, []string{"/usr/local/bin/claude"}},
				100: {1, []string{"/bin/zsh"}},
			},
			start:      400,
			wantClaude: 0,
			wantPi:     300,
			wantWindow: Window{PID: 300, Harness: HarnessPi},
		},
		{
			name: "claude under pi",
			tree: map[int32]node{
				400: {300, []string{"cc-present", "channel", "--no-tools"}},
				300: {200, []string{"/usr/local/bin/claude"}},
				200: {100, []string{"/opt/homebrew/bin/pi", "--mode", "rpc"}},
				100: {1, []string{"/bin/zsh"}},
			},
			start:      400,
			wantClaude: 300,
			wantPi:     0,
			wantWindow: Window{PID: 300, Harness: HarnessClaude},
		},
		{
			name: "other agent under pi",
			tree: map[int32]node{
				400: {300, []string{"cc-present", "channel"}},
				300: {200, []string{"cursor-agent", "run"}},
				200: {100, []string{"/opt/homebrew/bin/pi"}},
				100: {1, []string{"/bin/zsh"}},
			},
			start:      400,
			wantClaude: 0,
			wantPi:     0,
			wantWindow: Window{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lk := func(pid int32) (int32, []string, error) {
				n := tt.tree[pid]
				return n.ppid, n.argv, nil
			}
			if got := walk(tt.start, lk, IsClaude); got != tt.wantClaude {
				t.Fatalf("walk(IsClaude) = %d, want %d", got, tt.wantClaude)
			}
			if got := walk(tt.start, lk, IsPi); got != tt.wantPi {
				t.Fatalf("walk(IsPi) = %d, want %d", got, tt.wantPi)
			}
			if got := walkWindow(tt.start, lk); got != tt.wantWindow {
				t.Fatalf("walkWindow = %+v, want %+v", got, tt.wantWindow)
			}
		})
	}
}
