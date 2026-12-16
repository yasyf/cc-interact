package procs

import "testing"

func TestIsPi(t *testing.T) {
	cases := []struct {
		name string
		argv []string
		want bool
	}{
		{"bare pi", []string{"pi"}, true},
		{"padded process title", []string{"pi    "}, true},
		{"shim path", []string{"/Users/me/.local/share/mise/shims/pi", "--mode", "rpc"}, true},
		{"node package", []string{"node", "/opt/lib/node_modules/@earendil-works/pi-coding-agent/dist/cli.js"}, true},
		{"claude is not pi", []string{"claude"}, false},
		{"empty", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsPi(tc.argv); got != tc.want {
				t.Fatalf("IsPi(%q) = %v, want %v", tc.argv, got, tc.want)
			}
		})
	}
}

func TestWalkStopsAtPiForClaude(t *testing.T) {
	tree := map[int32]struct {
		ppid int32
		argv []string
	}{
		100: {ppid: 1, argv: []string{"claude"}},
		200: {ppid: 100, argv: []string{"pi    "}},
		300: {ppid: 200, argv: []string{"bash", "-c", "cci who"}},
	}
	lk := func(pid int32) (int32, []string, error) {
		n := tree[pid]
		return n.ppid, n.argv, nil
	}
	if got := walk(300, lk, IsClaude); got != 0 {
		t.Fatalf("walk(IsClaude) crossed pi to %d, want 0", got)
	}
	if got := walk(300, lk, IsPi); got != 200 {
		t.Fatalf("walk(IsPi) = %d, want 200", got)
	}
}
