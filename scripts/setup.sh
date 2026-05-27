#!/usr/bin/env bash
# setup.sh — Install Minikube, start cluster, deploy Strimzi Kafka Operator
# Run once before deploy.sh. Idempotent: safe to re-run.
set -euo pipefail

STRIMZI_VERSION="0.40.0"
NAMESPACE="kafka"

# ── Colour helpers ────────────────────────────────────────────────────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${BLUE}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

# ── 1. Install Minikube if missing ────────────────────────────────────────────
install_minikube() {
  if command -v minikube &>/dev/null; then
    success "Minikube already installed: $(minikube version --short)"
    return
  fi

  info "Installing Minikube..."
  OS="$(uname -s)"
  ARCH="$(uname -m)"

  case "$OS" in
    Linux)
      curl -Lo /tmp/minikube \
        "https://storage.googleapis.com/minikube/releases/latest/minikube-linux-${ARCH}"
      sudo install /tmp/minikube /usr/local/bin/minikube
      ;;
    Darwin)
      if command -v brew &>/dev/null; then
        brew install minikube
      else
        curl -Lo /tmp/minikube \
          "https://storage.googleapis.com/minikube/releases/latest/minikube-darwin-${ARCH}"
        sudo install /tmp/minikube /usr/local/bin/minikube
      fi
      ;;
    MINGW*|MSYS*|CYGWIN*)
      # Windows Git Bash / WSL — use winget or manual download
      warn "On Windows, run in PowerShell: winget install Kubernetes.minikube"
      warn "Then re-run this script."
      exit 1
      ;;
    *)
      error "Unsupported OS: $OS"
      ;;
  esac
  success "Minikube installed"
}

# ── 2. Start Minikube ─────────────────────────────────────────────────────────
start_minikube() {
  if minikube status 2>/dev/null | grep -q "Running"; then
    success "Minikube already running"
    return
  fi

  info "Starting Minikube (4 CPUs, 4 GB RAM)..."
  minikube start --cpus=4 --memory=4096 --driver=docker

  info "Enabling Minikube registry addon (for local image pushes)..."
  minikube addons enable registry

  success "Minikube started"
}

# ── 3. Deploy Strimzi Operator ────────────────────────────────────────────────
deploy_strimzi() {
  info "Creating namespace '$NAMESPACE'..."
  kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

  # Check if Strimzi CRDs are already installed
  if kubectl get crd kafkas.kafka.strimzi.io &>/dev/null; then
    success "Strimzi CRDs already present"
  else
    info "Installing Strimzi Kafka Operator v${STRIMZI_VERSION}..."
    STRIMZI_URL="https://strimzi.io/install/latest?namespace=${NAMESPACE}"
    kubectl create -f "$STRIMZI_URL" -n "$NAMESPACE"
    success "Strimzi operator manifests applied"
  fi

  info "Waiting for Strimzi operator to become ready (up to 3 min)..."
  kubectl wait deployment/strimzi-cluster-operator \
    -n "$NAMESPACE" \
    --for=condition=Available \
    --timeout=180s
  success "Strimzi operator is ready"
}

# ── 4. Deploy Kafka cluster ───────────────────────────────────────────────────
deploy_kafka() {
  SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
  MANIFEST="$SCRIPT_DIR/../kubernetes/kafka-cluster.yaml"

  info "Applying Kafka cluster manifest..."
  kubectl apply -f "$MANIFEST" -n "$NAMESPACE"

  info "Waiting for Kafka broker to become ready (up to 5 min)..."
  kubectl wait kafka/kafka-cluster \
    -n "$NAMESPACE" \
    --for=condition=Ready \
    --timeout=300s
  success "Kafka cluster is ready"
}

# ── Main ──────────────────────────────────────────────────────────────────────
echo ""
echo "========================================"
echo "  Kafka + Kubernetes Setup"
echo "========================================"
echo ""

install_minikube
start_minikube
deploy_strimzi
deploy_kafka

echo ""
success "=== Setup complete! Run ./deploy.sh next ==="
