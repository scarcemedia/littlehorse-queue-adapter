package main

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/littlehorse-enterprises/littlehorse/sdk-go/lhproto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeClient struct {
	count func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error)
	get   func(context.Context, *lhproto.TaskDefId) (*lhproto.TaskDef, error)
}

func (f fakeClient) CountTaskRun(ctx context.Context, req *lhproto.CountTaskRunRequest, _ ...grpc.CallOption) (*lhproto.Count, error) {
	return f.count(ctx, req)
}

func (f fakeClient) GetTaskDef(ctx context.Context, req *lhproto.TaskDefId, _ ...grpc.CallOption) (*lhproto.TaskDef, error) {
	if f.get != nil {
		return f.get(ctx, req)
	}
	return &lhproto.TaskDef{Id: req}, nil
}

func testConfig() config {
	return config{queues: map[string]string{"page-snapshots": "take-page-snapshot"}, rpcTimeout: time.Second, maxConcurrent: 2}
}

func TestQueueResponse(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count *lhproto.Count
		err   error
		code  int
		body  string
	}{
		{"positive", &lhproto.Count{Value: 40}, nil, 200, "{\"queueDepth\":40}\n"},
		{"zero", &lhproto.Count{Value: 0}, nil, 200, "{\"queueDepth\":0}\n"},
		{"negative", &lhproto.Count{Value: -1}, nil, 502, ""},
		{"nil", nil, nil, 502, ""},
		{"failure", nil, errors.New("sensitive-upstream-detail"), 502, ""},
		{"denied", nil, status.Error(codes.PermissionDenied, "sensitive-upstream-detail"), 502, ""},
		{"incompatible", nil, status.Error(codes.Unimplemented, "sensitive-upstream-detail"), 502, ""},
		{"unavailable", nil, status.Error(codes.Unavailable, "sensitive-upstream-detail"), 503, ""},
		{"quota", nil, status.Error(codes.ResourceExhausted, "sensitive-upstream-detail"), 503, ""},
		{"timeout", nil, context.DeadlineExceeded, 504, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			var calls int
			client := fakeClient{count: func(ctx context.Context, req *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
				calls++
				if req.TaskDefName != "take-page-snapshot" || req.Status != lhproto.TaskStatus_TASK_SCHEDULED {
					t.Errorf("wrong count filter: %v", req)
				}
				return tc.count, tc.err
			}}
			a := newAdapter(testConfig(), client, slog.New(slog.NewJSONHandler(&logs, nil)))
			r := httptest.NewRequest("GET", "/queues/page-snapshots?taskDef=other&tenant=other&endpoint=other", nil)
			w := httptest.NewRecorder()
			a.handler().ServeHTTP(w, r)
			if w.Code != tc.code || calls != 1 {
				t.Fatalf("code=%d calls=%d body=%s", w.Code, calls, w.Body)
			}
			if tc.body != "" && (w.Body.String() != tc.body || w.Header().Get("Content-Type") != "application/json") {
				t.Fatalf("unexpected response: %s, %s", w.Header(), w.Body)
			}
			if w.Header().Get("Cache-Control") != "no-store" {
				t.Fatal("missing no-store")
			}
			if strings.Contains(w.Body.String()+logs.String(), "sensitive-upstream-detail") {
				t.Fatal("leaked upstream details")
			}
			if tc.code != 200 && strings.Contains(w.Body.String(), "queueDepth") {
				t.Fatal("returned a count on failure")
			}
			if tc.code == 200 && logs.Len() != 0 {
				t.Fatal("logged a successful request")
			}
		})
	}
}

func TestLocalRoutesAndReadiness(t *testing.T) {
	client := fakeClient{count: func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		t.Fatal("local routes must not query LittleHorse")
		return nil, nil
	}}
	a := newAdapter(testConfig(), client, slog.Default())
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{"GET", "/queues/unknown", 404}, {"GET", "/queues/", 404},
		{"POST", "/queues/page-snapshots", 405}, {"GET", "/healthz", 200},
		{"GET", "/readyz", 503},
	} {
		w := httptest.NewRecorder()
		a.handler().ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.code || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s: %d %s", tc.method, tc.path, w.Code, w.Header())
		}
	}
	a.ready.Store(true)
	w := httptest.NewRecorder()
	a.handler().ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != 200 {
		t.Fatal("initialized adapter is not ready")
	}
}

func TestDeadlineAndCancellation(t *testing.T) {
	for _, cancelRequest := range []bool{false, true} {
		t.Run(map[bool]string{false: "deadline", true: "cancellation"}[cancelRequest], func(t *testing.T) {
			cfg := testConfig()
			cfg.rpcTimeout = 100 * time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			observed := make(chan error, 1)
			client := fakeClient{count: func(ctx context.Context, _ *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
				deadline, ok := ctx.Deadline()
				if !ok || time.Until(deadline) > 100*time.Millisecond {
					t.Error("RPC deadline missing or too long")
				}
				if cancelRequest {
					cancel()
				}
				<-ctx.Done()
				observed <- ctx.Err()
				return nil, ctx.Err()
			}}
			a := newAdapter(cfg, client, slog.Default())
			w := httptest.NewRecorder()
			a.handler().ServeHTTP(w, httptest.NewRequest("GET", "/queues/page-snapshots", nil).WithContext(ctx))
			want := context.DeadlineExceeded
			if cancelRequest {
				want = context.Canceled
			}
			if err := <-observed; !errors.Is(err, want) || w.Code < 500 {
				t.Fatalf("RPC error=%v HTTP=%d", err, w.Code)
			}
		})
	}
}

func TestConcurrencyBound(t *testing.T) {
	cfg := testConfig()
	cfg.maxConcurrent = 1
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	client := fakeClient{count: func(ctx context.Context, _ *lhproto.CountTaskRunRequest) (*lhproto.Count, error) {
		calls.Add(1)
		close(entered)
		select {
		case <-release:
			return &lhproto.Count{Value: 5}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	a := newAdapter(cfg, client, slog.Default())
	handler := a.handler()
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/queues/page-snapshots", nil))
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first RPC did not start")
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/queues/page-snapshots", nil))
	if w.Code != 503 || calls.Load() != 1 {
		t.Fatalf("concurrency not bounded: HTTP=%d RPC calls=%d", w.Code, calls.Load())
	}
	// Health remains independent even when all upstream slots are occupied.
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest("GET", "/healthz", nil))
	if w.Code != 200 {
		t.Fatal("saturation broke liveness")
	}
	// Cancel/drain the blocked call via its bounded RPC deadline.
	select {
	case <-finished:
	case <-time.After(2 * time.Second):
		t.Fatal("bounded RPC did not drain")
	}
}

func TestInitialization(t *testing.T) {
	for _, tc := range []struct {
		name   string
		getErr error
		getNil bool
		count  *lhproto.Count
		err    error
		ok     bool
	}{
		{"success", nil, false, &lhproto.Count{}, nil, true},
		{"unknown-taskdef", status.Error(codes.NotFound, "private"), false, nil, nil, false},
		{"missing-taskdef-response", nil, true, nil, nil, false},
		{"permission-denied", nil, false, nil, status.Error(codes.PermissionDenied, "private"), false},
		{"incompatible", nil, false, nil, status.Error(codes.Unimplemented, "private"), false},
		{"invalid-count", nil, false, &lhproto.Count{Value: -1}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := fakeClient{
				get: func(ctx context.Context, req *lhproto.TaskDefId) (*lhproto.TaskDef, error) {
					if _, ok := ctx.Deadline(); !ok {
						t.Error("initialization RPC has no deadline")
					}
					if tc.getNil {
						return nil, tc.getErr
					}
					return &lhproto.TaskDef{Id: req}, tc.getErr
				},
				count: func(context.Context, *lhproto.CountTaskRunRequest) (*lhproto.Count, error) { return tc.count, tc.err },
			}
			a := newAdapter(testConfig(), client, slog.Default())
			err := a.initialize(context.Background())
			if (err == nil) != tc.ok || a.ready.Load() != tc.ok {
				t.Fatalf("error=%v ready=%v", err, a.ready.Load())
			}
			if err != nil && strings.Contains(err.Error(), "private") {
				t.Fatal("initialization error leaked upstream details")
			}
		})
	}
}
