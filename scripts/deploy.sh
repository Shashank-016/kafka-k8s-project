#!/usr/bin/env bash
# deploy.sh — Build Docker images, load them into Minikube, deploy all K8s resources
set -euo pipefail

NAMESPACE="kafka"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${BLUE}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# ── 1. Verify prerequisites ───────────────────────────────────────────────────
preflight() {
  command -v minikube &>/dev/null || error "minikube not found. Run setup.sh first."
  command -v kubectl  &>/dev/null || error "kubectl not found."
  command -v docker   &>/dev/null || error "docker not found."
  minikube status 2>/dev/null | grep -q "Running" || error "Minikube not running. Run setup.sh first."
  success "Preflight checks passed"
}

# ── 2. Build Docker images ────────────────────────────────────────────────────
build_images() {
  info "Building kafka-producer image..."
  docker build -t kafka-producer:latest "$PROJECT_ROOT/producer"

  info "Building kafka-consumer image..."
  docker build -t kafka-consumer:latest "$PROJECT_ROOT/consumer"

  success "Docker images built"
}

# ── 3. Load images into Minikube ──────────────────────────────────────────────
# Minikube runs its own Docker daemon inside the VM. We load the images
# we just built on the host into the Minikube node so pods can pull them
# without a registry (imagePullPolicy: Never).
load_images() {
  info "Loading images into Minikube node..."
  minikube image load kafka-producer:latest
  minikube image load kafka-consumer:latest
  success "Images loaded into Minikube"
}

# ── 4. Apply Kubernetes manifests ─────────────────────────────────────────────
apply_manifests() {
  K8S_DIR="$PROJECT_ROOT/kubernetes"

  info "Applying ConfigMap..."
  kubectl apply -f "$K8S_DIR/configmap.yaml" -n "$NAMESPACE"

  info "Applying Producer Deployment..."
  kubectl apply -f "$K8S_DIR/producer-deployment.yaml" -n "$NAMESPACE"

  info "Applying Consumer Deployment..."
  kubectl apply -f "$K8S_DIR/consumer-deployment.yaml" -n "$NAMESPACE"

  success "All manifests applied"
}

# ── 5. Verify ─────────────────────────────────────────────────────────────────
verify() {
  info "Waiting for producer pod to be ready (up to 3 min)..."
  kubectl wait deployment/kafka-producer \
    -n "$NAMESPACE" \
    --for=condition=Available \
    --timeout=180s

  info "Waiting for consumer pod to be ready (up to 3 min)..."
  kubectl wait deployment/kafka-consumer \
    -n "$NAMESPACE" \
    --for=condition=Available \
    --timeout=180s

  echo ""
  info "=== Deployment Status ==="
  kubectl get pods -n "$NAMESPACE"
  echo ""
  kubectl get deployments -n "$NAMESPACE"
  echo ""

  PRODUCER_POD=$(kubectl get pod -n "$NAMESPACE" -l app=kafka-producer -o jsonpath='{.items[0].metadata.name}')
  CONSUMER_POD=$(kubectl get pod -n "$NAMESPACE" -l app=kafka-consumer -o jsonpath='{.items[0].metadata.name}')

  echo ""
  info "=== Producer logs (last 20 lines) ==="
  kubectl logs "$PRODUCER_POD" -n "$NAMESPACE" --tail=20

  echo ""
  info "=== Consumer logs (last 20 lines) ==="
  kubectl logs "$CONSUMER_POD" -n "$NAMESPACE" --tail=20

  echo ""
  success "=== Deployment verified! ==="
  echo ""
  echo "Useful commands:"
  echo "  kubectl logs -f $PRODUCER_POD -n $NAMESPACE   # Stream producer logs"
  echo "  kubectl logs -f $CONSUMER_POD -n $NAMESPACE   # Stream consumer logs"
  echo "  kubectl exec -it $CONSUMER_POD -n $NAMESPACE -- sqlite3 /data/metrics.db '.tables'"
}

# ── Main ──────────────────────────────────────────────────────────────────────
echo ""
echo "========================================"
echo "  Kafka + Kubernetes Deploy"
echo "========================================"
echo ""

preflight
build_images
load_images
apply_manifests
verify

success "Done!"
