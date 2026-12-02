# parqtel Deployment & Operations

This directory contains everything needed to deploy and operate parqtel in Kubernetes and Docker environments.

## 🚀 Quick Start (Existing Cluster)

If you already have a Kubernetes cluster configured and your `kubectl` context set:

1.  **Deploy parqtel**:
    ```bash
    make k8s-install
    ```
    *This uses the default dev values. To use custom values:*
    `VALUES_FILE=my-values.yaml make k8s-install`

2.  **Validate Deployment**:
    ```bash
    make k8s-validate
    ```
    *This runs `scripts/k8s/validate.sh` (Go E2E suite from `tests/e2e`) and `scripts/k8s/validate-hpa.sh`. Note: `validate.sh` currently does `cd e2e`, but the suite lives in `tests/e2e`; run `go test -v -tags e2e ./...` from `tests/e2e` directly until the script is fixed.*

3.  **Clean up**:
    ```bash
    make k8s-undeploy
    ```

## 🛠️ Local Development (Docker Compose)

For fast iteration without a Kubernetes cluster:

```bash
make local-up     # Spin up Parqtel, Prometheus, Grafana, load generator, MCP
make test-api     # Run a quick smoke test
make local-down   # Tear down the environment
```

## 🧪 Advanced: Local K8s (k3d)

If you need a local Kubernetes environment with a real API Aggregator and Ingress:

```bash
make local-k3d-up    # Setup k3d cluster and deploy
make local-k3d-down  # Destroy cluster
```

## 📁 Directory Structure

-   `k8s/`: Environment-specific overlays (`ci`, `dev`, `load-test`, `minimal`, `orbstack`, `production`), k3d config and helper scripts. The `make k8s-*` and `make local-k3d-*` targets call `scripts/k8s/`.
-   `systemd/`: Service units for bare-metal deployments.

> The Helm chart lives at `deploy/helm/parqtel/` (project root).
> The Docker Compose setup lives in `deploy/compose/` (`deploy/compose/docker-compose.yml`).
