package keepalive

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	grpcstatus "google.golang.org/grpc/status"
)

type fakeChecker struct{ status Status }

func (f fakeChecker) Check() Status { return f.status }

type pointerChecker struct{ status Status }

func (p *pointerChecker) Check() Status { return p.status }

func stopTestServer(t *testing.T, server Server) {
	t.Helper()
	t.Cleanup(func() {
		if err := server.Stop(context.Background()); err != nil {
			t.Errorf("stop keepalive server: %v", err)
		}
	})
}

// TestHTTPServerProcessLevel 验证默认行为（无 Checker）：server 在监听 → /health 返回 200 SERVING。
func TestHTTPServerProcessLevel(t *testing.T) {
	s := NewHTTPServer(WithAddress("127.0.0.1:0"))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	resp, err := http.Get(s.Endpoint())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code: got %d want 200", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["status"] != string(StatusServing) {
		t.Fatalf("status: got %v want SERVING", body["status"])
	}
}

// TestHTTPServerWithChecker 验证注入 Checker 返回 NotServing 时 → 503。
func TestHTTPServerWithChecker(t *testing.T) {
	s := NewHTTPServer(WithAddress("127.0.0.1:0"), WithChecker(fakeChecker{StatusNotServing}))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	resp, err := http.Get(s.Endpoint())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status code: got %d want 503", resp.StatusCode)
	}
}

func TestHTTPServerRejectsTypedNilChecker(t *testing.T) {
	var checker *pointerChecker
	s := NewHTTPServer(WithAddress("127.0.0.1:0"), WithChecker(checker))
	if err := s.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "nil checker") {
		t.Fatalf("Start error = %v, want typed-nil checker rejection", err)
	}
}

// TestHTTPServerWithDetail 验证 detail func 被 /health 序列化进响应。
func TestHTTPServerWithDetail(t *testing.T) {
	s := NewHTTPServer(WithAddress("127.0.0.1:0"), WithDetail(func() any {
		return map[string]any{"currentHeight": float64(1024)}
	}))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	resp, err := http.Get(s.Endpoint())
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	detail, ok := body["detail"].(map[string]any)
	if !ok {
		t.Fatalf("want detail object, got %v", body)
	}
	if detail["currentHeight"] != float64(1024) {
		t.Fatalf("detail.currentHeight: got %v want 1024", detail["currentHeight"])
	}
}

func TestHTTPServerNamedCheck(t *testing.T) {
	s := NewHTTPServer(
		WithAddress("127.0.0.1:0"),
		WithNamedChecker("active", fakeChecker{StatusNotServing}),
		WithNamedChecker("scanner", fakeChecker{StatusServing}),
		WithDetail(func() any { return map[string]any{"role": "standby"} }),
	)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	defaultResp, err := http.Get(s.Endpoint())
	if err != nil {
		t.Fatal(err)
	}
	defer defaultResp.Body.Close()
	if defaultResp.StatusCode != http.StatusOK {
		t.Fatalf("default status code = %d, want 200", defaultResp.StatusCode)
	}

	activeResp, err := http.Get(s.Endpoint() + "/active")
	if err != nil {
		t.Fatal(err)
	}
	defer activeResp.Body.Close()
	if activeResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("active status code = %d, want 503", activeResp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(activeResp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if body["check"] != "active" || body["status"] != string(StatusNotServing) {
		t.Fatalf("active response = %#v", body)
	}
	if detail, ok := body["detail"].(map[string]any); !ok || detail["role"] != "standby" {
		t.Fatalf("active detail = %#v", body["detail"])
	}

	unknownResp, err := http.Get(s.Endpoint() + "/unknown")
	if err != nil {
		t.Fatal(err)
	}
	defer unknownResp.Body.Close()
	if unknownResp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown status code = %d, want 404", unknownResp.StatusCode)
	}
}

func TestHTTPServerEndpointFormat(t *testing.T) {
	s := NewHTTPServer(WithAddress("127.0.0.1:0"))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)
	if !strings.HasPrefix(s.Endpoint(), "http://127.0.0.1:") || !strings.HasSuffix(s.Endpoint(), "/health") {
		t.Fatalf("endpoint format unexpected: %s", s.Endpoint())
	}
}

func TestHTTPServerExplicitEndpoint(t *testing.T) {
	s := NewHTTPServer(WithAddress("127.0.0.1:0"), WithEndpoint("http://example.com/health"))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)
	if s.Endpoint() != "http://example.com/health" {
		t.Fatalf("got %s want http://example.com/health", s.Endpoint())
	}
}

func TestHTTPServerRejectsTLSWithoutCertificate(t *testing.T) {
	s := NewHTTPServer(WithAddress("127.0.0.1:0"), WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	if err := s.Start(t.Context()); err == nil {
		t.Fatal("Start accepted a TLS config without a certificate source")
	}
}

func TestGRPCServerRejectsTLSWithoutCertificate(t *testing.T) {
	s := NewGRPCServer(WithAddress("127.0.0.1:0"), WithTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	if err := s.Start(t.Context()); err == nil {
		t.Fatal("Start accepted a TLS config without a certificate source")
	}
}

func dialGRPC(t *testing.T, ep string) (healthpb.HealthClient, func()) {
	t.Helper()
	addr := strings.TrimPrefix(ep, "grpc://")
	conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc dial %s: %v", addr, err)
	}
	return healthpb.NewHealthClient(conn), func() { _ = conn.Close() }
}

// TestGRPCServerProcessLevel 验证默认行为（无 Checker）：Start 后 health.Check = SERVING（对齐 tx7do）。
func TestGRPCServerProcessLevel(t *testing.T) {
	s := NewGRPCServer(WithAddress("127.0.0.1:0"))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	client, closeFn := dialGRPC(t, s.Endpoint())
	defer closeFn()
	resp, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("got %v want SERVING", resp.Status)
	}
}

// TestGRPCServerWithChecker 验证注入 Checker 后，后台 watchStatus 周期把 status 更新成 NOT_SERVING。
func TestGRPCServerWithChecker(t *testing.T) {
	s := NewGRPCServer(WithAddress("127.0.0.1:0"), WithChecker(fakeChecker{StatusNotServing}))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	client, closeFn := dialGRPC(t, s.Endpoint())
	defer closeFn()

	// watchStatus 每 1s 更新一次；轮询等到 NOT_SERVING
	deadline := time.Now().Add(3 * time.Second)
	for {
		resp, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{})
		if err == nil && resp.Status == healthpb.HealthCheckResponse_NOT_SERVING {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for NOT_SERVING, last resp=%v err=%v", resp, err)
		}
		time.Sleep(150 * time.Millisecond)
	}
}

func TestGRPCServerRejectsTypedNilChecker(t *testing.T) {
	var checker *pointerChecker
	s := NewGRPCServer(WithAddress("127.0.0.1:0"), WithChecker(checker))
	if err := s.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "nil checker") {
		t.Fatalf("Start error = %v, want typed-nil checker rejection", err)
	}
}

func TestGRPCServerNamedCheck(t *testing.T) {
	s := NewGRPCServer(
		WithAddress("127.0.0.1:0"),
		WithNamedChecker("active", fakeChecker{StatusNotServing}),
		WithNamedChecker("scanner", fakeChecker{StatusServing}),
	)
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)

	client, closeFn := dialGRPC(t, s.Endpoint())
	defer closeFn()
	defaultResp, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if defaultResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("default status = %v, want SERVING", defaultResp.Status)
	}
	activeResp, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{Service: "active"})
	if err != nil {
		t.Fatal(err)
	}
	if activeResp.Status != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("active status = %v, want NOT_SERVING", activeResp.Status)
	}
	if _, err := client.Check(context.Background(), &healthpb.HealthCheckRequest{Service: "unknown"}); grpcstatus.Code(err) != codes.NotFound {
		t.Fatalf("unknown check error = %v, want NotFound", err)
	}
}

func TestNamedCheckerValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		server Server
	}{
		{"http-invalid-name", NewHTTPServer(WithAddress("127.0.0.1:0"), WithNamedChecker("not/valid", fakeChecker{StatusServing}))},
		{"grpc-empty-name", NewGRPCServer(WithAddress("127.0.0.1:0"), WithNamedChecker("", fakeChecker{StatusServing}))},
		{"http-nil-checker", NewHTTPServer(WithAddress("127.0.0.1:0"), WithNamedChecker("active", nil))},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if err := tt.server.Start(t.Context()); err == nil {
				t.Fatal("Start accepted invalid named checker")
			}
		})
	}
}

func TestCheckerFunc(t *testing.T) {
	t.Parallel()

	checker := CheckerFunc(func() Status { return StatusServing })
	if got := checker.Check(); got != StatusServing {
		t.Fatalf("CheckerFunc status = %s, want SERVING", got)
	}
	var nilChecker CheckerFunc
	if got := nilChecker.Check(); got != StatusNotServing {
		t.Fatalf("nil CheckerFunc status = %s, want NOT_SERVING", got)
	}
}

func TestGRPCServerEndpointFormat(t *testing.T) {
	s := NewGRPCServer(WithAddress("127.0.0.1:0"))
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	stopTestServer(t, s)
	if !strings.HasPrefix(s.Endpoint(), "grpc://127.0.0.1:") {
		t.Fatalf("endpoint format unexpected: %s", s.Endpoint())
	}
}
