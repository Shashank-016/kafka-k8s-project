#!/usr/bin/env bash
# cleanup.sh — Tear down all resources, optionally stop Minikube
set -euo pipefail

NAMESPACE="kafka"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${BLUE}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }

echo ""
echo "========================================"
echo "  Kafka + Kubernetes Cleanup"
echo "========================================"
echo ""

# ── 1. Delete application deployments ────────────────────────────────────────
info "Deleting producer and consumer deployments..."
kubectl delete deployment kafka-producer kafka-consumer -n "$NAMESPACE" --ignore-not-found=true
kubectl delete configmap kafka-config -n "$NAMESPACE" --ignore-not-found=true
success "Application resources deleted"

# ── 2. Delete Kafka cluster ───────────────────────────────────────────────────
info "Deleting Kafka cluster and topic..."
kubectl delete kafka kafka-cluster -n "$NAMESPACE" --ignore-not-found=true
kubectl delete kafkatopic system-logs -n "$NAMESPACE" --ignore-not-found=true
success "Kafka resources deleted"

# ── 3. Uninstall Strimzi operator ─────────────────────────────────────────────
info "Removing Strimzi operator..."
STRIMZI_URL="https://strimzi.io/install/latest?namespace=${NAMESPACE}"
kubectl delete -f "$STRIMZI_URL" -n "$NAMESPACE" --ignore-not-found=true 2>/dev/null || true
success "Strimzi removed"

# ── 4. Delete namespace ───────────────────────────────────────────────────────
info "Deleting namespace '$NAMESPACE'..."
kubectl delete namespace "$NAMESPACE" --ignore-not-found=true
success "Namespace deleted"

# ── 5. Optionally stop Minikube ───────────────────────────────────────────────
echo ""
read -r -p "Stop Minikube cluster? [y/N] " REPLY
if [[ "$REPLY" =~ ^[Yy]$ ]]; then
  info "Stopping Minikube..."
  minikube stop
  success "Minikube stopped"
else
  warn "Minikube left running"
fi

echo ""
success "=== Cleanup complete ==="
