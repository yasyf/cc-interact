package daemon

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/yasyf/cc-interact/toolserver"
)

func validateToolServerConfig(appName string, cfg *ToolServerConfig) error {
	if cfg == nil {
		return nil
	}
	name := cmp.Or(strings.TrimSpace(cfg.Name), strings.TrimSpace(appName))
	if name == "" {
		return errors.New("daemon: tool server requires Name or AppName")
	}
	if name == "." || name == ".." || strings.ContainsAny(name, `/\`) {
		return fmt.Errorf("daemon: invalid tool server name %q", name)
	}
	if cfg.Tools == nil {
		return errors.New("daemon: tool server requires Tools")
	}
	return nil
}

func cloneToolServerConfig(cfg *ToolServerConfig) *ToolServerConfig {
	if cfg == nil {
		return nil
	}
	cp := *cfg
	cp.Aliases = slices.Clone(cfg.Aliases)
	return &cp
}

func (s *Server) startToolServer() error {
	cfg := s.toolServerCfg
	if cfg == nil {
		return nil
	}
	s.serveCtxMu.Lock()
	workerCtx := s.serveCtx
	s.serveCtxMu.Unlock()

	name := cmp.Or(strings.TrimSpace(cfg.Name), strings.TrimSpace(s.appName))
	ns := toolserver.ToolNamespace{
		Name:         name,
		Aliases:      slices.Clone(cfg.Aliases),
		Description:  cfg.Description,
		Instructions: cfg.Instructions,
	}
	catalog := toolserver.NewToolCatalog(ns, cfg.DefaultExposure, cfg.Tools(s))
	ln, err := toolserver.Listen(strings.TrimSpace(cfg.ToolsDir), name, s.runtimeBuild)
	if err != nil {
		return fmt.Errorf("daemon: tool server listen: %w", err)
	}
	srv := toolserver.New(toolserver.Config{
		Name:           name,
		Version:        s.runtimeBuild,
		Instructions:   cfg.Instructions,
		Catalog:        catalog,
		DefaultTimeout: cfg.DefaultTimeout,
	})

	s.toolMu.Lock()
	s.toolSrv = srv
	s.toolCatalog = catalog
	s.toolSocket = ln.SocketPath
	s.toolMu.Unlock()

	if !s.workers.Start(func() {
		defer func() {
			_ = ln.Close()
			s.toolMu.Lock()
			s.toolSrv = nil
			s.toolCatalog = nil
			s.toolSocket = ""
			s.toolMu.Unlock()
		}()
		if err := srv.Serve(workerCtx, ln); err != nil {
			s.log.Printf("tool server serve: %v", err)
		}
	}) {
		s.toolMu.Lock()
		s.toolSrv = nil
		s.toolCatalog = nil
		s.toolSocket = ""
		s.toolMu.Unlock()
		_ = ln.Close()
		return errors.New("daemon: tool server startup while draining")
	}

	s.log.Printf("tool server started; socket=%s", ln.SocketPath)
	return nil
}

func (s *Server) cancelToolCalls() {
	s.toolMu.Lock()
	srv := s.toolSrv
	s.toolMu.Unlock()
	if srv != nil {
		srv.CancelCalls()
	}
}

// NotifyToolsChanged refreshes the daemon's tool catalog from
// ToolServerConfig.Tools and broadcasts a tools.changed notification to all
// connected tool-server clients.
func (s *Server) NotifyToolsChanged(reason string) {
	s.toolMu.Lock()
	srv := s.toolSrv
	cat := s.toolCatalog
	cfg := s.toolServerCfg
	s.toolMu.Unlock()
	if srv == nil || cat == nil || cfg == nil {
		return
	}
	cat.Replace(cfg.Tools(s))
	srv.NotifyToolsChanged(reason)
}

// ToolSocketPath returns the bound Agent Core tool-server socket path while
// the daemon is serving, or "" when no tool server is active.
func (s *Server) ToolSocketPath() string {
	s.toolMu.Lock()
	defer s.toolMu.Unlock()
	return s.toolSocket
}
