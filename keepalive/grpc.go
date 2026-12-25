package keepalive

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// GRPCServer 基于 google.golang.org/grpc/health 的健康探针实现，兼容 grpc health v1 协议
// （k8s livenessProbe / service mesh / 服务发现可直接探活）。
//
// 无 Checker：Start 时默认 service 为 SERVING，Stop 时 Shutdown()→NOT_SERVING。
// 有默认或命名 Checker：后台 goroutine 周期性更新对应 service status。
type GRPCServer struct {
	opts      *options
	mu        sync.RWMutex
	lis       net.Listener
	server    *grpc.Server
	hs        *health.Server
	stopCh    chan struct{}
	watchDone chan struct{}
	serveDone chan error
}

// NewGRPCServer 创建 gRPC 健康探针。
func NewGRPCServer(opts ...Option) *GRPCServer {
	o := defaultOptions()
	for _, opt := range opts {
		opt(o)
	}
	return &GRPCServer{opts: o}
}

// Start begins serving the gRPC health protocol and, when configured, starts
// periodic business-health updates.
func (s *GRPCServer) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	if s.server != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive grpc server already started")
	}
	if err := validateServerTLSConfig(s.opts.tlsConfig); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive grpc: %w", err)
	}
	if err := validateDefaultChecker(s.opts.checker); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive grpc: %w", err)
	}
	if err := validateNamedCheckers(s.opts.checkers); err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive grpc: %w", err)
	}
	lis, err := net.Listen(s.opts.network, s.opts.address)
	if err != nil {
		s.mu.Unlock()
		return fmt.Errorf("keepalive grpc listen %s: %w", s.opts.address, err)
	}

	var server *grpc.Server
	if s.opts.tlsConfig != nil {
		server = grpc.NewServer(grpc.Creds(credentials.NewTLS(s.opts.tlsConfig)))
	} else {
		server = grpc.NewServer()
	}
	hs := health.NewServer()
	healthpb.RegisterHealthServer(server, hs)
	var stopCh, watchDone chan struct{}
	if s.opts.checker != nil || len(s.opts.checkers) > 0 {
		stopCh = make(chan struct{})
		watchDone = make(chan struct{})
	}
	s.lis = lis
	s.server = server
	s.hs = hs
	s.stopCh = stopCh
	s.watchDone = watchDone
	serveDone := make(chan error, 1)
	s.serveDone = serveDone
	defaultStatus := StatusServing
	if s.opts.checker != nil {
		defaultStatus = s.opts.checker.Check()
	}
	hs.SetServingStatus("", grpcHealthStatus(defaultStatus))
	for name, checker := range s.opts.checkers {
		hs.SetServingStatus(name, grpcHealthStatus(checker.Check()))
	}

	if stopCh != nil {
		go s.watchStatus(stopCh, watchDone, hs, s.opts.checker, s.opts.checkers)
	}
	go func() {
		err := server.Serve(lis)
		if errors.Is(err, grpc.ErrServerStopped) {
			err = nil
		}
		serveDone <- err
		close(serveDone)
	}()
	s.mu.Unlock()
	return nil
}

// Stop terminates health updates and gracefully stops the gRPC server within
// the supplied context deadline.
func (s *GRPCServer) Stop(ctx context.Context) error {
	s.mu.Lock()
	stopCh := s.stopCh
	watchDone := s.watchDone
	hs := s.hs
	server := s.server
	serveDone := s.serveDone
	s.stopCh = nil
	s.watchDone = nil
	s.hs = nil
	s.server = nil
	s.serveDone = nil
	s.lis = nil
	s.mu.Unlock()
	var stopErr error
	if stopCh != nil {
		close(stopCh)
		select {
		case <-watchDone:
		case <-ctx.Done():
			stopErr = ctx.Err()
		}
	}
	if hs != nil {
		hs.Shutdown() // 进程级：NOT_SERVING（对齐 tx7do）
	}
	if server != nil {
		if stopErr != nil {
			server.Stop()
		} else {
			stopped := make(chan struct{})
			go func() {
				server.GracefulStop()
				close(stopped)
			}()
			select {
			case <-stopped:
			case <-ctx.Done():
				server.Stop()
				<-stopped
				stopErr = ctx.Err()
			}
		}
	}
	if serveDone != nil {
		select {
		case err := <-serveDone:
			return errors.Join(stopErr, err)
		case <-ctx.Done():
			return errors.Join(stopErr, ctx.Err())
		}
	}
	return stopErr
}

// Endpoint returns the advertised endpoint or the active listener address.
func (s *GRPCServer) Endpoint() string {
	if s.opts.endpoint != "" {
		return s.opts.endpoint
	}
	s.mu.RLock()
	lis := s.lis
	s.mu.RUnlock()
	if lis == nil {
		return ""
	}
	return fmt.Sprintf("grpc://%s", lis.Addr().String())
}

// watchStatus 周期性用 Checker 判定结果更新 gRPC health status（业务级探活）。
func (*GRPCServer) watchStatus(stopCh <-chan struct{}, done chan<- struct{}, hs *health.Server,
	checker Checker, checkers map[string]Checker) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer close(done)
	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			if checker != nil {
				hs.SetServingStatus("", grpcHealthStatus(checker.Check()))
			}
			for name, namedChecker := range checkers {
				hs.SetServingStatus(name, grpcHealthStatus(namedChecker.Check()))
			}
		}
	}
}

func grpcHealthStatus(status Status) healthpb.HealthCheckResponse_ServingStatus {
	if status == StatusServing {
		return healthpb.HealthCheckResponse_SERVING
	}
	return healthpb.HealthCheckResponse_NOT_SERVING
}
