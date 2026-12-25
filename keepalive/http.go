package keepalive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

// HTTPServer 基于 net/http 的健康探针实现。
//
// 无 Checker：server 在监听 = /health 返回 200 SERVING。
// 有 Checker：每次 /health 请求实时调用 Checker.Check()；非 SERVING 返回 503。
type HTTPServer struct {
	opts   *options
	mu     sync.RWMutex
	lis    net.Listener
	server *http.Server
	done   chan error
}

// NewHTTPServer 创建 HTTP 健康探针。
func NewHTTPServer(opts ...Option) *HTTPServer {
	o := defaultOptions()
	for _, opt := range opts {
		opt(o)
	}
	return &HTTPServer{opts: o}
}

// Start begins serving the HTTP health endpoint.
func (s *HTTPServer) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.server != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive http server already started")
	}
	if err := validateServerTLSConfig(s.opts.tlsConfig); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive http: %w", err)
	}
	if err := validateDefaultChecker(s.opts.checker); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive http: %w", err)
	}
	if err := validateNamedCheckers(s.opts.checkers); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive http: %w", err)
	}
	lis, err := net.Listen(s.opts.network, s.opts.address)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive http listen %s: %w", s.opts.address, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.handleHealth)
	if len(s.opts.checkers) > 0 {
		mux.HandleFunc("/health/", s.handleNamedHealth)
	}
	server := &http.Server{
		Handler:           mux,
		TLSConfig:         s.opts.tlsConfig,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	done := make(chan error, 1)
	s.lis = lis
	s.server = server
	s.done = done

	go func() {
		var serveErr error
		if s.opts.tlsConfig != nil {
			serveErr = server.ServeTLS(lis, "", "")
		} else {
			serveErr = server.Serve(lis)
		}
		if errors.Is(serveErr, http.ErrServerClosed) {
			serveErr = nil
		}
		done <- serveErr
		close(done)
	}()
	s.mu.Unlock()
	return nil
}

// Stop gracefully shuts down the HTTP health endpoint within the supplied
// context deadline.
func (s *HTTPServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	server := s.server
	done := s.done
	s.lis = nil
	s.server = nil
	s.done = nil
	s.mu.Unlock()
	if server == nil {
		return nil
	}
	shutdownErr := server.Shutdown(ctx)
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}
	var serveErr error
	if done != nil {
		select {
		case serveErr = <-done:
		case <-ctx.Done():
			serveErr = ctx.Err()
		}
	}
	return errors.Join(shutdownErr, serveErr)
}

// Endpoint returns the advertised health URL or the active listener URL.
func (s *HTTPServer) Endpoint() string {
	if s.opts.endpoint != "" {
		return s.opts.endpoint
	}
	s.mu.RLock()
	lis := s.lis
	s.mu.RUnlock()
	if lis == nil {
		return ""
	}
	scheme := "http"
	if s.opts.tlsConfig != nil {
		scheme = "https"
	}
	return fmt.Sprintf("%s://%s/health", scheme, lis.Addr().String())
}

func (s *HTTPServer) handleHealth(w http.ResponseWriter, _ *http.Request) {
	status := StatusServing
	if s.opts.checker != nil {
		status = s.opts.checker.Check()
	}
	s.writeHealth(w, "", status)
}

func (s *HTTPServer) handleNamedHealth(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/health/")
	checker, ok := s.opts.checkers[name]
	if !ok || strings.ContainsRune(name, '/') {
		http.NotFound(w, r)
		return
	}
	s.writeHealth(w, name, checker.Check())
}

func (s *HTTPServer) writeHealth(w http.ResponseWriter, name string, status Status) {
	body := map[string]any{"status": string(status)}
	if name != "" {
		body["check"] = name
	}
	if s.opts.detail != nil {
		if d := s.opts.detail(); d != nil {
			body["detail"] = d
		}
	}
	code := http.StatusOK
	if status != StatusServing {
		code = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}
