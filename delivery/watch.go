package delivery

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

// WatchStreamSinkName is the Name returned by WatchStreamSink.
const WatchStreamSinkName = "watch-stream"

// WatchStreamSink writes each event's raw JSON payload as a single newline-
// terminated line to an io.Writer, matching `watch` / Monitor consumption.
type WatchStreamSink struct {
	mu  sync.Mutex
	out io.Writer
}

// NewWatchStreamSink builds a WatchStreamSink writing line-delimited JSON to out.
func NewWatchStreamSink(out io.Writer) *WatchStreamSink {
	return &WatchStreamSink{out: out}
}

// Name returns WatchStreamSinkName.
func (s *WatchStreamSink) Name() string { return WatchStreamSinkName }

// Deliver writes ev.Data followed by a newline to the underlying writer.
func (s *WatchStreamSink) Deliver(ctx context.Context, ev Event) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.out == nil {
		return errors.New("watch-stream: nil writer")
	}
	_, err := fmt.Fprintln(s.out, ev.Data)
	return err
}
