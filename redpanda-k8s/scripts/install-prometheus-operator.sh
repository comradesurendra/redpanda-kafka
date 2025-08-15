#!/bin/bash

# Install Prometheus Operator for Redpanda Monitoring
# This script installs the Prometheus Operator which provides the CRDs needed for monitoring

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-monitoring}"
RELEASE_NAME="${RELEASE_NAME:-prometheus-operator}"
TIMEOUT="${TIMEOUT:-300s}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1"
}

# Check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    if ! command -v kubectl &> /dev/null; then
        log_error "kubectl is not installed or not in PATH"
        exit 1
    fi
    
    if ! command -v helm &> /dev/null; then
        log_error "helm is not installed or not in PATH"
        exit 1
    fi
    
    # Check cluster connectivity
    if ! kubectl cluster-info &> /dev/null; then
        log_error "Cannot connect to Kubernetes cluster"
        exit 1
    fi
    
    log_success "Prerequisites check passed"
}

# Add Prometheus Community Helm repository
add_helm_repo() {
    log_info "Adding Prometheus Community Helm repository..."
    
    if helm repo list | grep -q "prometheus-community"; then
        log_info "Prometheus Community repository already exists, updating..."
        helm repo update prometheus-community
    else
        log_info "Adding Prometheus Community repository..."
        helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
        helm repo update
    fi
    
    log_success "Helm repository configured"
}

# Create monitoring namespace
create_namespace() {
    log_info "Creating monitoring namespace..."
    
    if kubectl get namespace "$NAMESPACE" &> /dev/null; then
        log_info "Namespace $NAMESPACE already exists"
    else
        kubectl create namespace "$NAMESPACE"
        log_success "Namespace $NAMESPACE created"
    fi
}

# Install Prometheus Operator
install_prometheus_operator() {
    log_info "Installing Prometheus Operator..."
    
    # Check if already installed
    if helm status "$RELEASE_NAME" -n "$NAMESPACE" &> /dev/null; then
        log_warning "Prometheus Operator is already installed"
        log_info "Current status:"
        helm status "$RELEASE_NAME" -n "$NAMESPACE"
        return 0
    fi
    
    # Install kube-prometheus-stack which includes Prometheus Operator
    log_info "Installing kube-prometheus-stack (includes Prometheus Operator)..."
    
    helm install "$RELEASE_NAME" prometheus-community/kube-prometheus-stack \
        --namespace "$NAMESPACE" \
        --timeout "$TIMEOUT" \
        --wait \
        --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
        --set prometheus.prometheusSpec.ruleSelectorNilUsesHelmValues=false \
        --set prometheus.prometheusSpec.podMonitorSelectorNilUsesHelmValues=false \
        --set prometheus.prometheusSpec.probeSelectorNilUsesHelmValues=false
    
    log_success "Prometheus Operator installed successfully"
}

# Verify installation
verify_installation() {
    log_info "Verifying Prometheus Operator installation..."
    
    # Check if CRDs are installed
    local crds=("prometheusrules.monitoring.coreos.com" "servicemonitors.monitoring.coreos.com" "podmonitors.monitoring.coreos.com")
    
    for crd in "${crds[@]}"; do
        if kubectl get crd "$crd" &> /dev/null; then
            log_success "CRD $crd is installed"
        else
            log_error "CRD $crd is not installed"
            return 1
        fi
    done
    
    # Check if Prometheus Operator pod is running
    log_info "Checking Prometheus Operator pods..."
    kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=kube-prometheus-stack-operator
    
    # Wait for pods to be ready
    log_info "Waiting for Prometheus Operator to be ready..."
    kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=kube-prometheus-stack-operator -n "$NAMESPACE" --timeout=300s
    
    log_success "Prometheus Operator is running and ready"
}

# Show access information
show_access_info() {
    log_info "Prometheus Operator installation completed!"
    echo
    log_info "Access Information:"
    log_info "==================="
    
    # Prometheus
    log_info "Prometheus UI:"
    log_info "  kubectl port-forward -n $NAMESPACE svc/$RELEASE_NAME-kube-prom-prometheus 9090:9090"
    log_info "  Then access: http://localhost:9090"
    echo
    
    # Grafana
    log_info "Grafana UI:"
    log_info "  kubectl port-forward -n $NAMESPACE svc/$RELEASE_NAME-grafana 3000:80"
    log_info "  Then access: http://localhost:3000"
    log_info "  Default credentials: admin / prom-operator"
    echo
    
    # AlertManager
    log_info "AlertManager UI:"
    log_info "  kubectl port-forward -n $NAMESPACE svc/$RELEASE_NAME-kube-prom-alertmanager 9093:9093"
    log_info "  Then access: http://localhost:9093"
    echo
    
    log_info "You can now deploy Redpanda with monitoring enabled!"
    log_info "Use: helm install my-redpanda ./redpanda-k8s"
}

# Main function
main() {
    log_info "Installing Prometheus Operator for Redpanda Monitoring"
    log_info "======================================================"
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Timeout: $TIMEOUT"
    echo
    
    check_prerequisites
    add_helm_repo
    create_namespace
    install_prometheus_operator
    verify_installation
    show_access_info
}

# Handle script arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -n|--namespace)
            NAMESPACE="$2"
            shift 2
            ;;
        -r|--release)
            RELEASE_NAME="$2"
            shift 2
            ;;
        -t|--timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: monitoring)"
            echo "  -r, --release RELEASE        Helm release name (default: prometheus-operator)"
            echo "  -t, --timeout TIMEOUT        Installation timeout (default: 300s)"
            echo "  -h, --help                   Show this help message"
            echo ""
            echo "This script installs the Prometheus Operator which provides the CRDs"
            echo "needed for Redpanda monitoring (PrometheusRule, ServiceMonitor, etc.)"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Run main function
main