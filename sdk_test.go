package main

import (
	"context"
	"crypto/tls"
	"encoding/pem"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type sdkServer struct {
	lhproto.UnimplementedLittleHorseServer
	count func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error)
}

func (s sdkServer) CountTaskRun(ctx context.Context, req *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
	return s.count(ctx, req)
}

func (s sdkServer) GetTaskDef(ctx context.Context, req *lhproto.TaskDefId) (*lhproto.TaskDef, error) {
	return &lhproto.TaskDef{Id: req}, nil
}

func startSDKServer(t *testing.T, server sdkServer) {
	t.Helper()
	setLHEnv(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	lhproto.RegisterLittleHorseServer(grpcServer, server)
	t.Cleanup(grpcServer.Stop)
	go func() {
		if err := grpcServer.Serve(listener); err != nil {
			t.Errorf("test gRPC server: %v", err)
		}
	}()
	t.Setenv("LHC_API_HOST", "127.0.0.1")
	t.Setenv("LHC_API_PORT", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
}

func TestOfficialSDKIntegration(t *testing.T) {
	var calls atomic.Int32
	startSDKServer(t, sdkServer{count: func(ctx context.Context, req *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		calls.Add(1)
		md, _ := metadata.FromIncomingContext(ctx)
		if got := md.Get("tenantid"); len(got) != 1 || got[0] != "test-tenant" {
			t.Errorf("SDK did not select configured tenant: %v", got)
		}
		if req.TaskDefName != "take-page-snapshot" || req.Status != lhproto.TaskStatus_TASK_SCHEDULED {
			t.Errorf("wrong SDK request: %v", req)
		}
		if calls.Load() > 2 {
			return nil, status.Error(codes.ResourceExhausted, "private quota detail")
		}
		return &lhproto.Count{Value: 40}, nil
	}})
	cfg := testConfig()
	client, conn, err := connect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	a := newAdapter(cfg, client, slog.Default())
	if err := a.initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, want := range []int{200, 503} {
		w := httptest.NewRecorder()
		a.handler().ServeHTTP(w, httptest.NewRequest("GET", "/queues/page-snapshots", nil))
		if w.Code != want {
			t.Fatalf("HTTP=%d want=%d body=%s", w.Code, want, w.Body)
		}
	}
	if calls.Load() != 3 {
		t.Fatalf("SDK retried a quota failure: calls=%d", calls.Load())
	}
}

func TestOfficialSDKCancellation(t *testing.T) {
	entered := make(chan struct{}, 1)
	upstreamCanceled := make(chan error, 1)
	startSDKServer(t, sdkServer{count: func(ctx context.Context, _ *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		entered <- struct{}{}
		<-ctx.Done()
		upstreamCanceled <- ctx.Err()
		return nil, ctx.Err()
	}})
	cfg := testConfig()
	client, conn, err := connect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	a := newAdapter(cfg, client, slog.Default())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.handler().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/queues/page-snapshots", nil).WithContext(ctx))
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("RPC did not start")
	}
	cancel()
	select {
	case <-upstreamCanceled:
	case <-time.After(time.Second):
		t.Fatal("HTTP cancellation did not reach gRPC server")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("HTTP request did not finish after cancellation")
	}
}

func TestConnectRejectsMissingHome(t *testing.T) {
	setLHEnv(t)
	t.Setenv("HOME", "")
	_, conn, err := connect(testConfig())
	if conn != nil {
		_ = conn.Close()
	}
	if err == nil {
		t.Fatal("SDK requires HOME; missing HOME must return an explicit error")
	}
}

func TestOAuthStallKeepsRequestsCancelableAndWorkBounded(t *testing.T) {
	setLHEnv(t)
	entered, release := make(chan struct{}, 8), make(chan struct{})
	defer close(release)
	tokenServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		http.Error(w, "token service unavailable", 503)
	}))
	t.Cleanup(tokenServer.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: tokenServer.TLS.Certificates})))
	lhproto.RegisterLittleHorseServer(grpcServer, sdkServer{count: func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		t.Error("unauthenticated request reached count RPC")
		return nil, status.Error(codes.Unauthenticated, "no token")
	}})
	t.Cleanup(grpcServer.Stop)
	go func() { _ = grpcServer.Serve(listener) }()
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tokenServer.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LHC_API_HOST", "127.0.0.1")
	t.Setenv("LHC_API_PORT", strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	t.Setenv("LHC_API_PROTOCOL", "TLS")
	t.Setenv("LHC_CA_CERT", caPath)
	t.Setenv("LHC_OAUTH_CLIENT_ID", "adapter")
	t.Setenv("LHC_OAUTH_CLIENT_SECRET", "test-secret")
	t.Setenv("LHC_OAUTH_ACCESS_TOKEN_URL", tokenServer.URL)
	cfg := testConfig()
	cfg.rpcTimeout = 500 * time.Millisecond
	oldClient := http.DefaultClient
	t.Cleanup(func() { http.DefaultClient = oldClient })
	client, conn, err := connect(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	// Trust the local token server without changing SDK authentication behavior.
	http.DefaultClient.Transport = tokenServer.Client().Transport
	a := newAdapter(cfg, client, slog.New(slog.NewJSONHandler(io.Discard, nil)))
	handler := a.handler()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", "/queues/page-snapshots", nil).WithContext(ctx))
		first <- w.Code
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("OAuth token request did not start")
	}
	cancel()
	select {
	case code := <-first:
		if code != 503 {
			t.Fatalf("cancellation: HTTP=%d", code)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("OAuth acquisition blocked HTTP cancellation")
	}
	second := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", "/queues/page-snapshots", nil))
		second <- w.Code
	}()
	deadline := time.After(time.Second)
	for len(a.slots) != 2 {
		select {
		case <-deadline:
			t.Fatal("canceled SDK work must retain its concurrency slot until it finishes")
		case <-time.After(time.Millisecond):
		}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/queues/page-snapshots", nil))
	if w.Code != 503 {
		t.Fatalf("outstanding OAuth work exceeded concurrency bound: HTTP=%d", w.Code)
	}
	select {
	case code := <-second:
		if code != 504 {
			t.Fatalf("deadline: HTTP=%d", code)
		}
	case <-time.After(800 * time.Millisecond):
		t.Fatal("OAuth refresh mutex blocked RPC deadline")
	}
	// Wait for the SDK's bounded token calls to finish before restoring globals.
	deadline = time.After(3 * time.Second)
	for len(a.slots) != 0 {
		select {
		case <-deadline:
			t.Fatal("SDK token calls did not eventually finish")
		case <-time.After(time.Millisecond):
		}
	}
}
