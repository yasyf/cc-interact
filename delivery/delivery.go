// Package delivery abstracts how cc-interact delivers subject events to an
// agent across harnesses: Claude Code MCP channels, Cursor IDE MCP Apps,
// Cursor Cloud Agents steer API, and line-delimited watch streams.
package delivery

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/yasyf/cc-interact/channel"
	"github.com/yasyf/cc-interact/consume"
	"github.com/yasyf/cc-interact/event"
)

// Event is one subject event frame delivered to a DeliverySink.
type Event struct {
	SubjectID string
	Seq       int64
	Type      string
	Data      string
}

// DeliverySink delivers one subject event to an agent surface. Returning a
// non-nil error propagates back to the stream consumer so its persisted cursor
// does not advance past an undelivered event (at-least-once).
type DeliverySink interface {
	// Name returns a stable identifier for this sink.
	Name() string
	// Deliver sends ev to the sink's target surface.
	Deliver(ctx context.Context, ev Event) error
}

// Notifier writes a JSON-RPC server-initiated notification (satisfied by
// *channel.Server).
type Notifier interface {
	Notify(method string, params any) error
}

// StreamOptions configures StreamToSink. The zero value delivers every event
// until ctx is cancelled or the stream ends.
type StreamOptions struct {
	// Filter, when non-nil, admits only event types for which it returns true;
	// unadmitted events are skipped while the stream cursor still advances.
	Filter func(eventType string) bool
	// StopAfter, when non-nil, ends the stream cleanly after Deliver succeeds
	// for an event where StopAfter returns true (for example a terminal event
	// or --once).
	StopAfter func(ev Event) bool
}

// MultiSink fans each delivered event out to multiple sinks in order. Every
// sink runs; any delivery errors are joined so the stream cursor does not
// advance past a failed delivery.
type MultiSink struct {
	sinks []DeliverySink
}

// NewMultiSink builds a MultiSink fanning out to sinks, skipping nil entries.
func NewMultiSink(sinks ...DeliverySink) *MultiSink {
	out := make([]DeliverySink, 0, len(sinks))
	for _, s := range sinks {
		if s != nil {
			out = append(out, s)
		}
	}
	return &MultiSink{sinks: out}
}

// Name identifies the fan-out sink.
func (m *MultiSink) Name() string { return "multi" }

// Deliver sends ev to every configured sink and joins any errors.
func (m *MultiSink) Deliver(ctx context.Context, ev Event) error {
	var errs []error
	for _, s := range m.sinks {
		if err := s.Deliver(ctx, ev); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// StreamToSink consumes src via consume.ConsumeEvents and delivers each frame
// to sink. A channel.window_moved frame ends the stream with
// channel.ErrWindowMoved without calling sink.Deliver. Any sink error
// propagates so the consumer's cursor does not advance past an undelivered
// event.
func StreamToSink(ctx context.Context, src consume.StreamSource, sink DeliverySink, opts StreamOptions) error {
	if sink == nil {
		return errors.New("delivery: nil sink")
	}
	moved := false
	err := consume.ConsumeEvents(ctx, src, func(seq int64, data string) (bool, error) {
		typ := eventType(data)
		if typ == event.TypeWindowMoved {
			moved = true
			return true, nil
		}
		if opts.Filter != nil && !opts.Filter(typ) {
			return false, nil
		}
		ev := Event{
			SubjectID: src.SubjectID,
			Seq:       seq,
			Type:      typ,
			Data:      data,
		}
		if err := sink.Deliver(ctx, ev); err != nil {
			return false, err
		}
		if opts.StopAfter != nil && opts.StopAfter(ev) {
			return true, nil
		}
		return false, nil
	})
	if moved {
		return channel.ErrWindowMoved
	}
	return err
}

func eventType(data string) string {
	var e struct {
		Type string `json:"type"`
	}
	_ = json.Unmarshal([]byte(data), &e)
	return e.Type
}
