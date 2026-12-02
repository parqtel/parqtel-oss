# parqtel E2E Test Suite

This directory contains the end-to-end test suite for parqtel, written in Go using `client-go`.

## Prerequisites

- Go 1.26+ (`go.mod` declares `go 1.26.0`)
- A Kubernetes cluster (kind, k3d, etc.)
- `helm` and `kubectl` installed and in PATH
- `KUBECONFIG` environment variable set

## Running Tests

To run the full suite (from `tests/e2e/`):
```bash
go test -v -tags e2e ./... -namespace parqtel -parqtel-url http://parqtel.localhost
```

Flags (`main_test.go`): `-namespace` (default `parqtel-e2e`), `-release-name`,
`-image-tag` (`dev`), `-values-file` (`../../deploy/k8s/overlays/ci/values.yaml`),
`-parqtel-url` (`http://localhost:8080`).

To run a specific test:
```bash
go test -v -tags e2e -run TestInstallation ./tests/
```

To run only security tests:
```bash
go test -v -tags e2e,security ./tests/
```

## Build Tags

- `e2e`: Required for all tests in this suite.
- `slow`: Long-running tests (load tests, persistence checks).
- `security`: Security posture and RBAC tests.
- `resilience`: Failure injection and recovery tests.
- `promql`: PromQL function tests (`11_promql_functions_test.go`); runs without `e2e`.

Combinations in use: `e2e && security` (02, 10), `e2e && slow` (05, 07),
`e2e && resilience` (06).
