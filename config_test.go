package main

import (
	"strings"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	cfg, err := loadConfig(strings.NewReader(`
# Queue names can be edited in a ConfigMap.
queues:
  - alias: image-resizes
    taskDef: resize-image
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.queues["image-resizes"] != "resize-image" || cfg.rpcTimeout != 2*time.Second || cfg.maxConcurrent != 8 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	cfg, err = loadConfig(strings.NewReader(`{"queues":[{"alias":"q","taskDef":"Task-1"}],"rpcTimeout":"500ms","maxConcurrentRequests":2}`))
	if err != nil || cfg.rpcTimeout != 500*time.Millisecond || cfg.maxConcurrent != 2 {
		t.Fatalf("explicit settings: %+v, %v", cfg, err)
	}
}

func TestRejectInvalidConfig(t *testing.T) {
	for _, input := range []string{
		`{}`, `null`, `{"queues":[]}`, `{"queues":[{}]}`,
		`{"queues":[{"alias":"q","taskDef":""}]}`,
		`{"queues":[{"alias":"../q","taskDef":"task"}]}`,
		`{"queues":[{"alias":"q","taskDef":"bad task"}]}`,
		`{"queues":[{"alias":"q","taskDef":"task"},{"alias":"q","taskDef":"other"}]}`,
		`{"queues":[{"alias":"q","taskDef":"task","typo":true}]}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"rpcTimeout":"bad"}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"rpcTimeout":"0s"}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"rpcTimeout":"31s"}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"maxConcurrentRequests":0}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"maxConcurrentRequests":1025}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"rpcTimeout":null}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"maxConcurrentRequests":null}`,
		`{"queues":[{"alias":"q","alias":"other","taskDef":"task"}]}`,
		`{"queues":[{"alias":"q","taskDef":"task"}],"rpcTimeout":"2s","rpcTimeout":"1s"}`,
		`{"queues":[{"alias":"q","taskDef":"task"}]} {}`,
		"queues: [{alias: q, taskDef: task}]\nrpcTimeout:",
		"queues: [null, {alias: q, taskDef: task}]",
		"queues: [{alias: q, taskDef: task}]\nrpcTimeout: 2s\nrpcTimeout: 1s",
		"queues: [{alias: q, taskDef: task}]\nmaxConcurrentRequests: 2.0",
		"queues: [{alias: true, taskDef: task}]",
		"queues: [{alias: q, taskDef: task, typo: true}]",
		"queues: [{alias: q, taskDef: task}]\n---\n{}",
	} {
		t.Run(input, func(t *testing.T) {
			if _, err := loadConfig(strings.NewReader(input)); err == nil {
				t.Fatal("accepted invalid configuration")
			}
		})
	}
}

func setLHEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"LHC_API_HOST", "LHC_API_PORT", "LHC_API_PROTOCOL", "LHC_TENANT_ID",
		"LHC_CA_CERT", "LHC_CLIENT_CERT", "LHC_CLIENT_KEY",
		"LHC_OAUTH_CLIENT_ID", "LHC_OAUTH_CLIENT_SECRET", "LHC_OAUTH_ACCESS_TOKEN_URL",
		"LHC_OAUTH_SERVER_URL", "LHC_OAUTH_CREDENTIALS_LOCATION",
		"LHC_GRPC_KEEPALIVE_TIME_MS", "LHC_GRPC_KEEPALIVE_TIMEOUT_MS",
		"LHC_GRPC_RESOURCE_EXHAUSTED_RETRY",
	} {
		t.Setenv(key, "")
	}
	t.Setenv("LHC_API_HOST", "localhost")
	t.Setenv("LHC_API_PORT", "2023")
	t.Setenv("LHC_TENANT_ID", "test-tenant")
}

func TestValidateLHEnv(t *testing.T) {
	setLHEnv(t)
	if err := validateLHEnv(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LHC_API_PROTOCOL", "TLS")
	t.Setenv("LHC_OAUTH_CLIENT_ID", "adapter")
	t.Setenv("LHC_OAUTH_CLIENT_SECRET", "not-a-real-secret")
	t.Setenv("LHC_OAUTH_ACCESS_TOKEN_URL", "https://identity.example/token")
	if err := validateLHEnv(); err != nil {
		t.Fatal(err)
	}
}

func TestRejectInvalidLHEnv(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"LHC_API_HOST", ""}, {"LHC_API_PORT", ""}, {"LHC_TENANT_ID", ""},
		{"LHC_API_HOST", "https://user:secret@example.com"},
		{"LHC_API_PORT", "65536"}, {"LHC_API_PORT", "0"}, {"LHC_API_PORT", "two"},
		{"LHC_API_PROTOCOL", "ssl"}, {"LHC_TENANT_ID", "bad tenant"},
		{"LHC_CLIENT_CERT", "missing"}, {"LHC_CA_CERT", "missing"},
		{"LHC_OAUTH_CLIENT_SECRET", "must-not-appear-in-errors"},
		{"LHC_OAUTH_SERVER_URL", "https://identity.example"},
		{"LHC_GRPC_KEEPALIVE_TIME_MS", "bad"}, {"LHC_GRPC_KEEPALIVE_TIMEOUT_MS", "-1"},
		{"LHC_GRPC_RESOURCE_EXHAUSTED_RETRY", "true"},
		{"LHC_GRPC_RESOURCE_EXHAUSTED_RETRY", "bad"},
	} {
		t.Run(tc.key+"/"+tc.value, func(t *testing.T) {
			setLHEnv(t)
			t.Setenv(tc.key, tc.value)
			err := validateLHEnv()
			if err == nil {
				t.Fatal("accepted invalid SDK configuration")
			}
			if strings.Contains(err.Error(), "must-not-appear-in-errors") {
				t.Fatal("error leaked secret")
			}
		})
	}
}
