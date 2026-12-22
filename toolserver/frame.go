package toolserver

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

var (
	errFrameTooLarge = errors.New("frame exceeds maximum size")
	errFrameEncode   = errors.New("marshal frame")
)

func readLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var buf []byte
	exceeded := false
	for {
		chunk, err := r.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			if !exceeded {
				if len(buf)+len(chunk) > maxBytes+2 {
					exceeded = true
					buf = nil
				} else {
					buf = append(buf, chunk...)
				}
			}
			continue
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if exceeded {
					return nil, errFrameTooLarge
				}
				if len(buf) == 0 && len(chunk) == 0 {
					return nil, io.EOF
				}
				buf = append(buf, chunk...)
				if len(buf) > maxBytes {
					return nil, errFrameTooLarge
				}
				return stripOptionalCR(buf), nil
			}
			return nil, err
		}
		if exceeded {
			return nil, errFrameTooLarge
		}
		line := chunk
		if len(buf) > 0 {
			line = append(buf, chunk...)
		} else {
			line = append([]byte(nil), chunk...)
		}
		if len(line) > 0 && line[len(line)-1] == '\n' {
			line = line[:len(line)-1]
		}
		line = stripOptionalCR(line)
		if len(line) > maxBytes {
			return nil, errFrameTooLarge
		}
		return line, nil
	}
}

func stripOptionalCR(line []byte) []byte {
	if len(line) > 0 && line[len(line)-1] == '\r' {
		return line[:len(line)-1]
	}
	return line
}

func writeFrame(conn net.Conn, mu *sync.Mutex, msg any, maxBytes int, timeout time.Duration) error {
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("%w: %w", errFrameEncode, err)
	}
	payload = append(payload, '\n')
	if maxBytes > 0 && len(payload) > maxBytes {
		return fmt.Errorf("%w: %d > %d", errFrameTooLarge, len(payload), maxBytes)
	}
	mu.Lock()
	defer mu.Unlock()
	if timeout > 0 {
		if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
			return fmt.Errorf("set write deadline: %w", err)
		}
	}
	for len(payload) > 0 {
		n, err := conn.Write(payload)
		if err != nil {
			return fmt.Errorf("write frame: %w", err)
		}
		payload = payload[n:]
	}
	return nil
}
