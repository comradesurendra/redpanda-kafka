#!/bin/bash

# Redpanda Kubernetes Deployment Script
# This script performs pre-flight checks and deploys Redpanda using Helm

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHART_PATH="${CHART_PATH:-./}"
VALUES_FILE="${VALUES_FILE:-values.yaml}"
TIMEOUT="${TIMEOUT:-600s}"
DRY_RUN="${DRY_RUN:-false}"
AUTO_ROLLBACK="${AUTO_ROLLBACK:-false}"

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

# Check if required tools are installed
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    local missing_tools=()
    
    if ! command -v kubectl &> /dev/null; then
        missing_tools+=("kubectl")
    fi
    
    if ! command -v helm &> /dev/null; then
        missing_tools+=("helm")
    fi
    
    if [ ${#missing_tools[@]} -ne 0 ]; then
        log_error "Missing required tools: ${missing_tools[*]}"
        log_error "Please install the missing tools and try again"
        exit 1
    fi
    
    log_success "All prerequisites are installed"
}

# Check Kubernetes cluster connectivity
check_cluster_connectivity() {
    log_info "Checking Kubernetes cluster connectivity..."
    
    if ! kubectl cluster-info &> /dev/null; then
        log_error "Cannot connect to Kubernetes cluster"
        log_error "Please check your kubeconfig and cluster connectivity"
        exit 1
    fi
    
    log_success "Kubernetes cluster is accessible"
}

# Check cluster resources and adjust configuration if needed
check_cluster_resources() {
    log_info "Checking cluster resources..."
    
    # Run detailed resource validation
    local validation_script="$CHART_PATH/scripts/validate-resources.sh"
    if [ -f "$validation_script" ]; then
        log_info "Running detailed resource validation..."
        if "$validation_script" --namespace "$NAMESPACE"; then
            log_success "Detailed resource validation passed"
        else
            log_error "Detailed resource validation failed"
            
            # Check if we should adjust resource configuration (requirement 1.4)
            log_warning "Cluster has resource constraints, checking if configuration adjustment is needed..."
            
            # Get cluster resource information for adjustment
            local nodes_info
            nodes_info=$(kubectl get nodes -o json)
            
            local allocatable_cpu=0
            local allocatable_memory=0
            local schedulable_nodes=0
            
            # Calculate allocatable resources
            while IFS= read -r node; do
                local ready_status taints cpu_allocatable memory_allocatable
                ready_status=$(echo "$node" | jq -r '.status.conditions[] | select(.type=="Ready") | .status')
                taints=$(echo "$node" | jq -r '.spec.taints // [] | length')
                cpu_allocatable=$(echo "$node" | jq -r '.status.allocatable.cpu')
                memory_allocatable=$(echo "$node" | jq -r '.status.allocatable.memory' | sed 's/Ki$//')
                
                if [ "$ready_status" = "True" ] && [ "$taints" -eq 0 ]; then
                    schedulable_nodes=$((schedulable_nodes + 1))
                    allocatable_cpu=$((allocatable_cpu + cpu_allocatable))
                    allocatable_memory=$((allocatable_memory + memory_allocatable))
                fi
            done < <(echo "$nodes_info" | jq -c '.items[]')
            
            local allocatable_memory_gi=$((allocatable_memory / 1024 / 1024))
            
            # Suggest resource adjustments
            log_info "Cluster resource summary:"
            log_info "  Schedulable nodes: $schedulable_nodes"
            log_info "  Allocatable CPU: ${allocatable_cpu} cores"
            log_info "  Allocatable Memory: ${allocatable_memory_gi} Gi"
            
            # Calculate adjusted resource requests
            local max_replicas=$schedulable_nodes
            if [ "$max_replicas" -gt 3 ]; then
                max_replicas=3
            fi
            
            local cpu_per_replica=$((allocatable_cpu * 80 / 100 / max_replicas))  # Use 80% of available CPU
            local memory_per_replica=$((allocatable_memory_gi * 80 / 100 / max_replicas))  # Use 80% of available memory
            
            if [ "$cpu_per_replica" -lt 1 ]; then
                cpu_per_replica=1
            fi
            if [ "$memory_per_replica" -lt 2 ]; then
                memory_per_replica=2
            fi
            
            log_warning "Suggested resource adjustments for constrained cluster:"
            log_warning "  Replicas: $max_replicas (instead of 3)"
            log_warning "  CPU per replica: ${cpu_per_replica} cores"
            log_warning "  Memory per replica: ${memory_per_replica}Gi"
            log_warning ""
            log_warning "To apply these adjustments, update your values.yaml file:"
            log_warning "  statefulset.replicas: $max_replicas"
            log_warning "  resources.requests.cpu: ${cpu_per_replica}000m"
            log_warning "  resources.requests.memory: ${memory_per_replica}Gi"
            log_warning "  resources.limits.cpu: $((cpu_per_replica * 2))000m"
            log_warning "  resources.limits.memory: $((memory_per_replica * 2))Gi"
            
            exit 1
        fi
    else
        log_warning "Resource validation script not found, performing basic checks..."
        
        # Basic resource check as fallback
        local nodes_info
        nodes_info=$(kubectl get nodes -o json)
        
        local allocatable_cpu=0
        local allocatable_memory=0
        
        while IFS= read -r node; do
            local ready_status taints cpu_allocatable memory_allocatable
            ready_status=$(echo "$node" | jq -r '.status.conditions[] | select(.type=="Ready") | .status')
            taints=$(echo "$node" | jq -r '.spec.taints // [] | length')
            cpu_allocatable=$(echo "$node" | jq -r '.status.allocatable.cpu')
            memory_allocatable=$(echo "$node" | jq -r '.status.allocatable.memory' | sed 's/Ki$//')
            
            if [ "$ready_status" = "True" ] && [ "$taints" -eq 0 ]; then
                allocatable_cpu=$((allocatable_cpu + cpu_allocatable))
                allocatable_memory=$((allocatable_memory + memory_allocatable))
            fi
        done < <(echo "$nodes_info" | jq -c '.items[]')
        
        local allocatable_memory_gi=$((allocatable_memory / 1024 / 1024))
        
        log_info "Basic cluster resources:"
        log_info "  Allocatable CPU: ${allocatable_cpu} cores"
        log_info "  Allocatable Memory: ${allocatable_memory_gi} Gi"
        
        # Check minimum requirements for Redpanda (3 replicas * 1 CPU + 2Gi memory each)
        local required_cpu=3
        local required_memory=6
        
        if [ "$allocatable_cpu" -lt "$required_cpu" ]; then
            log_error "Insufficient CPU resources. Required: ${required_cpu} cores, Available: ${allocatable_cpu} cores"
            exit 1
        fi
        
        if [ "$allocatable_memory_gi" -lt "$required_memory" ]; then
            log_error "Insufficient memory resources. Required: ${required_memory} Gi, Available: ${allocatable_memory_gi} Gi"
            exit 1
        fi
        
        log_success "Basic cluster resource check passed"
    fi
}

# Check storage availability
check_storage_availability() {
    log_info "Checking storage availability..."
    
    # Check if storage classes are available
    local storage_classes
    storage_classes=$(kubectl get storageclass -o json)
    
    if [ "$(echo "$storage_classes" | jq '.items | length')" -eq 0 ]; then
        log_warning "No storage classes found in the cluster"
        log_warning "Persistent volumes may not be provisioned automatically"
    else
        log_info "Available storage classes:"
        echo "$storage_classes" | jq -r '.items[] | "  - \(.metadata.name) (provisioner: \(.provisioner))"'
    fi
    
    # Check for default storage class
    local default_sc
    default_sc=$(echo "$storage_classes" | jq -r '.items[] | select(.metadata.annotations["storageclass.kubernetes.io/is-default-class"] == "true") | .metadata.name')
    
    if [ -n "$default_sc" ]; then
        log_success "Default storage class found: $default_sc"
    else
        log_warning "No default storage class found"
        log_warning "You may need to specify a storage class in values.yaml"
    fi
}

# Check for monitoring CRDs and adjust configuration
check_monitoring_crds() {
    log_info "Checking for Prometheus Operator CRDs..."
    
    local monitoring_crds=("prometheusrules.monitoring.coreos.com" "servicemonitors.monitoring.coreos.com")
    local missing_crds=()
    
    for crd in "${monitoring_crds[@]}"; do
        if ! kubectl get crd "$crd" &> /dev/null; then
            missing_crds+=("$crd")
        fi
    done
    
    if [ ${#missing_crds[@]} -gt 0 ]; then
        log_warning "Missing Prometheus Operator CRDs: ${missing_crds[*]}"
        log_warning "Monitoring features will be disabled for this deployment"
        
        # Create temporary values file with monitoring disabled in the chart directory
        local temp_values="$CHART_PATH/values-no-monitoring-temp-$(date +%s).yaml"
        cp "$CHART_PATH/$VALUES_FILE" "$temp_values"
        cat >> "$temp_values" << EOF

# Automatically disabled monitoring due to missing CRDs
monitoring:
  enabled: false
  serviceMonitor:
    enabled: false
  grafana:
    enabled: false
  prometheusRule:
    enabled: false
EOF
        
        # Update VALUES_FILE to use just the filename (relative to CHART_PATH)
        VALUES_FILE="$(basename "$temp_values")"
        
        log_info "Created temporary values file with monitoring disabled: $temp_values"
        log_info "To enable monitoring, install Prometheus Operator first:"
        log_info "  $CHART_PATH/scripts/install-prometheus-operator.sh"
        
        # Set cleanup trap to remove temporary file
        trap "rm -f '$temp_values'" EXIT
    else
        log_success "All required monitoring CRDs are available"
    fi
}

# Validate Helm chart
validate_helm_chart() {
    log_info "Validating Helm chart..."
    
    if [ ! -f "$CHART_PATH/Chart.yaml" ]; then
        log_error "Chart.yaml not found in $CHART_PATH"
        exit 1
    fi
    
    if [ ! -f "$CHART_PATH/$VALUES_FILE" ]; then
        log_error "Values file $VALUES_FILE not found in $CHART_PATH"
        exit 1
    fi
    
    # Check for monitoring CRDs and adjust configuration if needed
    check_monitoring_crds
    
    # Lint the Helm chart
    if ! helm lint "$CHART_PATH" --values "$CHART_PATH/$VALUES_FILE"; then
        log_error "Helm chart validation failed"
        exit 1
    fi
    
    log_success "Helm chart validation passed"
}

# Create namespace if it doesn't exist
create_namespace() {
    log_info "Checking namespace: $NAMESPACE"
    
    if ! kubectl get namespace "$NAMESPACE" &> /dev/null; then
        log_info "Creating namespace: $NAMESPACE"
        kubectl create namespace "$NAMESPACE"
        log_success "Namespace $NAMESPACE created"
    else
        log_info "Namespace $NAMESPACE already exists"
    fi
}

# Deploy Redpanda using Helm
deploy_redpanda() {
    log_info "Deploying Redpanda..."
    
    local helm_args=(
        "upgrade"
        "--install"
        "$RELEASE_NAME"
        "$CHART_PATH"
        "--namespace" "$NAMESPACE"
        "--values" "$CHART_PATH/$VALUES_FILE"
        "--timeout" "$TIMEOUT"
        "--wait"
        "--wait-for-jobs"
    )
    
    if [ "$DRY_RUN" = "true" ]; then
        helm_args+=("--dry-run")
        log_info "Running in dry-run mode"
    fi
    
    # Store deployment start time for rollback purposes
    local deployment_start_time
    deployment_start_time=$(date +%s)
    
    if helm "${helm_args[@]}"; then
        log_success "Redpanda deployment completed successfully"
        
        # Store successful deployment info
        echo "$deployment_start_time" > "/tmp/redpanda-deployment-${RELEASE_NAME}-${NAMESPACE}.timestamp"
        
        return 0
    else
        log_error "Redpanda deployment failed"
        
        # Trigger automatic rollback if enabled
        if [ "${AUTO_ROLLBACK:-false}" = "true" ]; then
            log_warning "Auto-rollback is enabled, attempting to rollback..."
            if command -v "$CHART_PATH/scripts/rollback.sh" &> /dev/null; then
                "$CHART_PATH/scripts/rollback.sh" --namespace "$NAMESPACE" --release "$RELEASE_NAME" --auto
            else
                log_warning "Rollback script not found, manual rollback may be required"
            fi
        fi
        
        return 1
    fi
}

# Run post-deployment health verification
run_post_deployment_health_check() {
    if [ "$DRY_RUN" = "true" ]; then
        log_info "Skipping health check in dry-run mode"
        return 0
    fi
    
    log_info "Running post-deployment health verification..."
    
    local health_script="$CHART_PATH/scripts/health-check.sh"
    if [ -f "$health_script" ]; then
        if "$health_script" --namespace "$NAMESPACE" --release "$RELEASE_NAME"; then
            log_success "Post-deployment health verification passed"
            return 0
        else
            log_error "Post-deployment health verification failed"
            
            # Trigger automatic rollback if enabled and health check fails
            if [ "${AUTO_ROLLBACK:-false}" = "true" ]; then
                log_warning "Health check failed and auto-rollback is enabled"
                local rollback_script="$CHART_PATH/scripts/rollback.sh"
                if [ -f "$rollback_script" ]; then
                    "$rollback_script" --namespace "$NAMESPACE" --release "$RELEASE_NAME" --check --auto-rollback
                fi
            fi
            return 1
        fi
    else
        log_warning "Health check script not found at $health_script"
        log_warning "Skipping post-deployment health verification"
        return 0
    fi
}

# Main deployment function
main() {
    log_info "Starting Redpanda deployment process..."
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Chart Path: $CHART_PATH"
    log_info "  Values File: $VALUES_FILE"
    log_info "  Timeout: $TIMEOUT"
    log_info "  Dry Run: $DRY_RUN"
    log_info "  Auto Rollback: ${AUTO_ROLLBACK:-false}"
    echo
    
    # Run pre-flight checks
    check_prerequisites
    check_cluster_connectivity
    check_cluster_resources
    check_storage_availability
    validate_helm_chart
    
    # Deploy Redpanda
    create_namespace
    
    if deploy_redpanda; then
        # Run post-deployment health verification (requirement 1.3)
        if run_post_deployment_health_check; then
            if [ "$DRY_RUN" != "true" ]; then
                log_success "Redpanda has been deployed and verified successfully!"
                log_info "You can check the deployment status with:"
                log_info "  kubectl get pods -n $NAMESPACE"
                log_info "  helm status $RELEASE_NAME -n $NAMESPACE"
                log_info ""
                log_info "To run additional validation:"
                log_info "  $CHART_PATH/scripts/health-check.sh -n $NAMESPACE -r $RELEASE_NAME"
                log_info "  $CHART_PATH/scripts/e2e-validation.sh -n $NAMESPACE"
            else
                log_info "Dry run completed successfully"
            fi
        else
            log_error "Deployment completed but health verification failed"
            exit 1
        fi
    else
        log_error "Deployment failed"
        exit 1
    fi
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
        -c|--chart)
            CHART_PATH="$2"
            shift 2
            ;;
        -f|--values)
            VALUES_FILE="$2"
            shift 2
            ;;
        -t|--timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN="true"
            shift
            ;;
        --auto-rollback)
            AUTO_ROLLBACK="true"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo "  -c, --chart CHART            Path to Helm chart (default: ./)"
            echo "  -f, --values VALUES          Values file name (default: values.yaml)"
            echo "  -t, --timeout TIMEOUT        Deployment timeout (default: 600s)"
            echo "      --dry-run                Run in dry-run mode"
            echo "      --auto-rollback          Enable automatic rollback on failure"
            echo "  -h, --help                   Show this help message"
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