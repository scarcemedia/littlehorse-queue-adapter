# LittleHorse Queue Adapter Implementation Plan

> **For agentic workers:** Use executing-plans to implement this plan task-by-task.

**Goal:** Expose LittleHorse task counts to KEDA and publish a standalone image.

**Architecture:** A standard-library HTTP server uses a narrow, injected interface
matching official SDK RPCs. Configuration and initialization precede serving;
queue requests are bounded and uncached. Execute inline in the existing worktree.

**Tech Stack:** Go 1.27.2, official LittleHorse root module v1.3.1, SDK dependencies,
net/http, encoding/json, log/slog, testing, Docker and GitHub Actions.

## Global constraints

- One configured tenant per process; exact allowlisted TaskDefs only.
- No controller, gRPC scaler, database, polling, application retry or cache.
- Never expose raw upstream errors or credentials, including in logs.
- Count API minimum v1.2.0; pin SDK v1.3.1 and document v1.3.1 server caveats.
- No cluster deployment or KEDA installation.

## Task 1: Configuration and SDK connection

Files: `go.mod`, `go.sum`, `config.go`, `config_test.go`, `sdk.go`, `sdk_test.go`.

Interfaces: `loadConfig(io.Reader) (config, error)` returns validated queues,
timeout and concurrency; `validateLHEnv() error` validates SDK-consumed settings.
`connect(config) (lhproto.LittleHorseClient, *grpc.ClientConn, error)` creates the
SDK client once with default resource-exhausted retries disabled.

- [ ] Write table tests rejecting missing/duplicate queues, unknown JSON fields,
  invalid duration/concurrency and malformed/incomplete SDK settings. A literal
  positive fixture maps page-snapshots to take-page-snapshot with a 2s deadline.
- [ ] Run `go test ./...` and observe missing implementation failures.
- [ ] Implement strict JSON decoding, startup validation and SDK construction.
- [ ] Use an in-process gRPC server to check actual SDK tenant propagation,
  connection reuse, request fields, upstream error handling and initialization.
- [ ] Run `go test ./...` before moving on.

## Task 2: HTTP contract and process lifecycle

Files: `adapter.go`, `adapter_test.go`, `main.go`.

Interface: `taskClient` has only SDK-shaped CountTaskRun and GetTaskDef methods;
`newAdapter(config, taskClient, *slog.Logger) *adapter` exposes `handler()` and
`initialize(context.Context) error`. Readiness uses atomic state.

- [ ] Write tests with an injected RPC boundary: literal counts 40 and 0;
  unconfigured alias 404; errors/negative/nil responses non-2xx without details;
  deadline/cancellation reach upstream; saturated concurrency returns 503 and
  never starts another RPC; health probes make no calls.
- [ ] Observe failing tests, then implement the routes, semaphore, safe logging,
  one-time initialization and response validation.
- [ ] Add signal-driven bounded shutdown, HTTP timeouts and connection closing.
- [ ] Run `go test ./...` and `go test -race ./...`.

## Task 3: Image, examples, documentation and CI

Files: `Dockerfile`, `.dockerignore`, `examples/config.json`,
`examples/kubernetes.yaml`, `.github/workflows/ci.yml`,
`.github/workflows/docker-build.yml`, `.github/workflows/release-on-main.yml`,
`README.md`.

- [ ] Add explicit-version multi-stage Go build and non-root runtime with CA roots.
- [ ] Add ConfigMap, externally provisioned Secret references, Deployment, Service
  and ScaledObject targeting an existing worker StatefulSet in its own namespace.
  Use AverageValue, queueDepth, five tasks/pod, minimum one, maximum twenty,
  300s downscale stabilization and one pod/60s downscale rate. Set KEDA timeout
  to 3s, above the adapter's 2s RPC deadline.
- [ ] Document network-policy selectors/DNS/OAuth egress, SDK authentication,
  versioned source references, retry caveats, scale semantics and smoke commands.
- [ ] Mirror existing self-hosted registry workflows, gating image publication on
  reusable Go CI including race tests. Main publishes dated releases and latest;
  branches publish branch_SHA images. No deploy job.
- [ ] Run `gofmt`, `go test ./...`, `go test -race ./...`, `go vet ./...`, a Linux
  compile, and available YAML/workflow validation. Record Docker/live-server
  checks as unexecuted if their runtime is unavailable.
- [ ] Review the full diff and commits, commit intended files, push and create PR
  with `gh pr create`; return its URL.
