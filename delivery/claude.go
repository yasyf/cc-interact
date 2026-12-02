package delivery

import (
	"context"
	"errors"
)

const (
	// ClaudeChannelSinkName is the Name returned by ClaudeChannelSink.
	ClaudeChannelSinkName = "claude-channel"
	// DefaultClaudeNotifyMethod is the JSON-RPC notification method Claude Code
	// turns into a <channel> tag.
	DefaultClaudeNotifyMethod = "notifications/claude/channel"
)

// ClaudeChannelSink pushes subject events over a Claude Code MCP channel
// server via JSON-RPC notifications (notifications/claude/channel by default).
type ClaudeChannelSink struct {
	notifier Notifier
	method   string
}

// NewClaudeChannelSink builds a ClaudeChannelSink backed by notifier. When
// method is empty, DefaultClaudeNotifyMethod is used.
func NewClaudeChannelSink(notifier Notifier, method string) *ClaudeChannelSink {
	if method == "" {
		method = DefaultClaudeNotifyMethod
	}
	return &ClaudeChannelSink{notifier: notifier, method: method}
}

// Name returns ClaudeChannelSinkName.
func (s *ClaudeChannelSink) Name() string { return ClaudeChannelSinkName }

// Method returns the JSON-RPC notification method this sink emits.
func (s *ClaudeChannelSink) Method() string { return s.method }

// Deliver pushes ev as a channel notification carrying content and meta.
func (s *ClaudeChannelSink) Deliver(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.notifier == nil {
		return errors.New("claude-channel: nil notifier")
	}
	return s.notifier.Notify(s.method, map[string]any{
		"content": ev.Data,
		"meta": map[string]any{
			"type":       ev.Type,
			"subject_id": ev.SubjectID,
		},
	})
}
