package toolserver

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Listener wraps a bound tool-server Unix domain socket and removes its socket
// and optional pointer file on Close only if they still match the bound inodes.
type Listener struct {
	net.Listener
	SocketPath  string
	PointerPath string
	sockStat    os.FileInfo
	ptrStat     os.FileInfo
}

// DefaultToolsDir resolves the Agent Core tools directory from
// $AGENT_CORE_TOOLS_DIR or ~/.local/state/agent-core/tools.
func DefaultToolsDir() (string, error) {
	if dir := strings.TrimSpace(os.Getenv(ToolsDirEnv)); dir != "" {
		return dir, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("resolve home directory: %w", err)
	}
	return filepath.Join(home, ".local", "state", "agent-core", "tools"), nil
}

// Listen binds <toolsDir>/<name>.sock (mode 0600 inside a mode 0700 directory).
// When the natural path exceeds MaxSocketPathBytes, Listen binds a shortened
// socket and atomically writes a <toolsDir>/<name>.json pointer file.
func Listen(toolsDir, name, version string) (*Listener, error) {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return nil, fmt.Errorf("toolserver: invalid daemon name %q", name)
	}
	if toolsDir == "" {
		var err error
		toolsDir, err = DefaultToolsDir()
		if err != nil {
			return nil, err
		}
	}
	if err := ensureDir(toolsDir); err != nil {
		return nil, err
	}
	natural := filepath.Join(toolsDir, name+".sock")
	if len([]byte(natural)) <= MaxSocketPathBytes {
		return bindSocket(natural, "", name, version)
	}
	shortPath, err := shortenedSocketPath(toolsDir, name)
	if err != nil {
		return nil, err
	}
	return bindSocket(shortPath, filepath.Join(toolsDir, name+".json"), name, version)
}

func bindSocket(sockPath, ptrPath, name, version string) (*Listener, error) {
	if len([]byte(sockPath)) > MaxSocketPathBytes {
		return nil, fmt.Errorf("socket path %q exceeds %d UTF-8 bytes", sockPath, MaxSocketPathBytes)
	}
	if err := ensureDir(filepath.Dir(sockPath)); err != nil {
		return nil, err
	}
	if err := clearStaleSocket(sockPath); err != nil {
		return nil, err
	}
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", sockPath, err)
	}
	if uln, ok := ln.(*net.UnixListener); ok {
		uln.SetUnlinkOnClose(false)
	}
	if err := os.Chmod(sockPath, 0o600); err != nil {
		return nil, errors.Join(fmt.Errorf("chmod socket %s: %w", sockPath, err), ln.Close(), removeIfExists(sockPath))
	}
	sockStat, err := os.Lstat(sockPath)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("stat bound socket %s: %w", sockPath, err), ln.Close(), removeIfExists(sockPath))
	}
	l := &Listener{
		Listener:    ln,
		SocketPath:  sockPath,
		PointerPath: ptrPath,
		sockStat:    sockStat,
	}
	if ptrPath != "" {
		ptrStat, err := writePointer(ptrPath, PointerFile{
			V:       ProtocolVersion,
			Name:    name,
			Socket:  sockPath,
			PID:     os.Getpid(),
			Version: version,
		})
		if err != nil {
			return nil, errors.Join(err, l.Close())
		}
		l.ptrStat = ptrStat
	}
	return l, nil
}

func (l *Listener) Close() error {
	var errs []error
	if l.Listener != nil {
		if err := l.Listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	if l.SocketPath != "" && l.sockStat != nil {
		if cur, err := os.Lstat(l.SocketPath); err == nil && os.SameFile(l.sockStat, cur) {
			if err := os.Remove(l.SocketPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	if l.PointerPath != "" && l.ptrStat != nil {
		if cur, err := os.Lstat(l.PointerPath); err == nil && os.SameFile(l.ptrStat, cur) {
			if err := os.Remove(l.PointerPath); err != nil && !errors.Is(err, fs.ErrNotExist) {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func removeIfExists(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func ensureDir(dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create directory %s: %w", dir, err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("chmod directory %s: %w", dir, err)
	}
	return nil
}

func clearStaleSocket(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("lstat %s: %w", path, err)
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("refusing to unlink non-socket path %s (mode %s)", path, info.Mode())
	}
	conn, err := net.DialTimeout("unix", path, 200*time.Millisecond)
	if err == nil {
		_ = conn.Close()
		return fmt.Errorf("socket %s is already served by a live process", path)
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove stale socket %s: %w", path, err)
	}
	return nil
}

func shortenedSocketPath(toolsDir, name string) (string, error) {
	sum := sha256.Sum256([]byte(filepath.Join(toolsDir, name)))
	shortName := hex.EncodeToString(sum[:8]) + ".sock"
	inToolsDir := filepath.Join(toolsDir, shortName)
	if len([]byte(inToolsDir)) <= MaxSocketPathBytes {
		return inToolsDir, nil
	}
	runtimeDir := filepath.Join(string(os.PathSeparator)+"tmp", fmt.Sprintf("agent-core-%d", os.Getuid()))
	if err := ensureDir(runtimeDir); err != nil {
		return "", err
	}
	candidate := filepath.Join(runtimeDir, shortName)
	if len([]byte(candidate)) > MaxSocketPathBytes {
		return "", fmt.Errorf("shortened socket path %q exceeds %d UTF-8 bytes", candidate, MaxSocketPathBytes)
	}
	return candidate, nil
}

func writePointer(path string, ptr PointerFile) (os.FileInfo, error) {
	raw, err := json.Marshal(ptr)
	if err != nil {
		return nil, fmt.Errorf("marshal pointer: %w", err)
	}
	raw = append(raw, '\n')
	tmp := filepath.Join(filepath.Dir(path), fmt.Sprintf(".%s.%d.tmp", filepath.Base(path), os.Getpid()))
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return nil, fmt.Errorf("write pointer temp file %s: %w", tmp, err)
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return nil, fmt.Errorf("rename pointer file %s: %w", path, err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("stat pointer file %s: %w", path, err)
	}
	return info, nil
}
