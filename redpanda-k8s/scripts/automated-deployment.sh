#!/bin/bash

# Automated Redpanda Deployment Script with Full Lifecycle Management
# This script provides complete deployment automation including:
# - Pre-flight resource validation and configuration checks
# - Automated deployment with monitoring
# - Post-deployment health verification and testing
# - Automatic rollback on failures
# - Comprehensive reporting and logging

set -euo pipefail

# Script metadata
SCRIPT_VERSION="1.0.0"
SCRIPT_NAME="Automated Redpanda Deployment"

# Configuration with defaults
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHART_PATH="${CHART_PATH:-./}"
VALUES_FILE="${VALUES_FILE:-values.yaml}"
TIMEOUT="${TIMEOUT:-600s}"
DRY_RUN="${DRY_RUN:-false}"
AUTO_ROLLBACK="${AUTO_ROLLBACK:-true}"
SKIP_PREFLIGHT="${SKIP_PREFLIGHT:-false}"
SKIP_POSTFLIGHT="${SKIP_POSTFLIGHT:-false}"
VALIDATION_TIMEOUT="${VALIDATION_TIMEOUT:-300}"
MONITORING_ENABLED="${MONITORING_ENABLED:-true}"
BACKUP_ENABLED="${BACKUP_ENABLED:-true}"

# Logging configuration
LOG_LEVEL="${LOG_LEVEL:-INFO}"
LOG_FILE="/tmp/redpanda-deployment-$(date +%Y%m%d-%H%M%S).log"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Enhanced logging functions
log_debug() {
    if [ "$LOG_LEVEL" = "DEBUG" ]; then
        echo -e "${PURPLE}[DEBUG]${NC} $1" | tee -a "$LOG_FILE"
    fi
}

log_info() {
    echo -e "${BLUE}[INFO]${NC} $1" | tee -a "$LOG_FILE"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1" | tee -a "$LOG_FILE"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1" | tee -a "$LOG_FILE"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1" | tee -a "$LOG_FILE"
}

log_step() {
    echo -e "${CYAN}[STEP]${NC} $1" | tee -a "$LOG_FILE"
}

# Initialize logging
init_logging() {
    log_info "$SCRIPT_NAME v$SCRIPT_VERSION"
    log_info "Log file: $LOG_FILE"
    log_info "Started at: $(date)"
    echo
}

# Cleanup function
cleanup() {
    local exit_code=$?
    log_info "Cleanup initiated (exit code: $exit_code)"
    
    # Archive logs if deployment failed
    if [ $exit_code -ne 0 ]; then
        local archive_dir="/tmp/redpanda-deployment-failure-$(date +%Y%m%d-%H%M%S)"
        mkdir -p "$archive_dir"
        
        # Copy logs
        cp "$LOG_FILE" "$archive_dir/" 2>/dev/null || true
        
        # Collect cluster state
        kubectl get all -n "$NAMESPACE" -o yaml > "$archive_dir/cluster-state.yaml" 2>/dev/null || true
        kubectl get events -n "$NAMESPACE" --sort-by='.lastTimestamp' > "$archive_dir/events.txt" 2>/dev/null || true
        kubectl describe pods -n "$NAMESPACE" > "$archive_dir/pod-descriptions.txt" 2>/dev/null || true
        
        log_error "Deployment failed. Debug information archived to: $archive_dir"
    fi
    
    log_info "Cleanup completed"
}

# Set up signal handlers
trap cleanup EXIT
trap 'log_error "Script interrupted"; exit 130' INT TERM

# Validate prerequisites
validate_prerequisites() {
    log_step "Validating prerequisites..."
    
    local missing_tools=()
    local required_tools=("kubectl" "helm" "jq" "curl")
    
    for tool in "${required_tools[@]}"; do
        if ! command -v "$tool" &> /dev/null; then
            missing_tools+=("$tool")
        fi
    done
    
    if [ ${#missing_tools[@]} -ne 0 ]; then
        log_error "Missing required tools: ${missing_tools[*]}"
        log_error "Please install the missing tools and try again"
        return 1
    fi
    
    # Check Kubernetes connectivity
    if ! kubectl cluster-info &> /dev/null; then
        log_error "Cannot connect to Kubernetes cluster"
        log_error "Please check your kubeconfig and cluster connectivity"
        return 1
    fi
    
    # Check Helm
    if ! helm version &> /dev/null; then
        log_error "Helm is not properly configured"
        return 1
    fi
    
    # Validate chart path
    if [ ! -f "$CHART_PATH/Chart.yaml" ]; then
        log_error "Helm chart not found at $CHART_PATH/Chart.yaml"
        return 1
    fi
    
    # Validate values file
    if [ ! -f "$CHART_PATH/$VALUES_FILE" ]; then
        log_error "Values file not found at $CHART_PATH/$VALUES_FILE"
        return 1
    fi
    
    log_success "Prerequisites validation passed"
    return 0
}

# Create backup of existing deployment
create_backup() {
    if [ "$BACKUP_ENABLED" != "true" ] || [ "$DRY_RUN" = "true" ]; then
        log_info "Backup skipped (backup disabled or dry-run mode)"
        return 0
    fi
    
    log_step "Creating backup of existing deployment..."
    
    local backup_dir="/tmp/redpanda-backup-$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$backup_dir"
    
    # Check if release exists
    if helm status "$RELEASE_NAME" -n "$NAMESPACE" &> /dev/null; then
        log_info "Existing release found, creating backup..."
        
        # Backup Helm release
        helm get all "$RELEASE_NAME" -n "$NAMESPACE" > "$backup_dir/helm-release.yaml" 2>/dev/null || true
        helm get values "$RELEASE_NAME" -n "$NAMESPACE" > "$backup_dir/helm-values.yaml" 2>/dev/null || true
        
        # Backup Kubernetes resources
        kubectl get all -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_dir/k8s-resources.yaml" 2>/dev/null || true
        kubectl get pvc -n "$NAMESPACE" -o yaml > "$backup_dir/pvcs.yaml" 2>/dev/null || true
        kubectl get configmap -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_dir/configmaps.yaml" 2>/dev/null || true
        kubectl get secret -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_dir/secrets.yaml" 2>/dev/null || true
        
        log_success "Backup created at: $backup_dir"
        echo "$backup_dir" > "/tmp/redpanda-backup-location-${RELEASE_NAME}-${NAMESPACE}.txt"
    else
        log_info "No existing release found, skipping backup"
        rm -rf "$backup_dir"
    fi
    
    return 0
}

# Run comprehensive pre-flight checks
run_preflight_checks() {
    if [ "$SKIP_PREFLIGHT" = "true" ]; then
        log_warning "Pre-flight checks skipped by user request"
        return 0
    fi
    
    log_step "Running comprehensive pre-flight checks..."
    
    local preflight_passed=true
    
    # Resource validation
    local validation_script="$CHART_PATH/scripts/validate-resources.sh"
    if [ -f "$validation_script" ]; then
        log_info "Running resource validation..."
        if "$validation_script" --namespace "$NAMESPACE"; then
            log_success "Resource validation passed"
        else
            log_error "Resource validation failed"
            preflight_passed=false
        fi
    else
        log_warning "Resource validation script not found at $validation_script"
    fi
    
    # Chart validation
    log_info "Validating Helm chart..."
    if helm lint "$CHART_PATH" --values "$CHART_PATH/$VALUES_FILE"; then
        log_success "Helm chart validation passed"
    else
        log_error "Helm chart validation failed"
        preflight_passed=false
    fi
    
    # Dry-run deployment test
    log_info "Running deployment dry-run test..."
    if helm upgrade --install "$RELEASE_NAME" "$CHART_PATH" \
        --namespace "$NAMESPACE" \
        --values "$CHART_PATH/$VALUES_FILE" \
        --dry-run --debug > /dev/null 2>&1; then
        log_success "Deployment dry-run test passed"
    else
        log_error "Deployment dry-run test failed"
        preflight_passed=false
    fi
    
    if [ "$preflight_passed" = true ]; then
        log_success "All pre-flight checks passed"
        return 0
    else
        log_error "Pre-flight checks failed"
        return 1
    fi
}

# Execute the deployment
execute_deployment() {
    log_step "Executing Redpanda deployment..."
    
    # Create namespace if it doesn't exist
    if ! kubectl get namespace "$NAMESPACE" &> /dev/null; then
        log_info "Creating namespace: $NAMESPACE"
        kubectl create namespace "$NAMESPACE"
    fi
    
    # Prepare Helm command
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
        "--create-namespace"
    )
    
    if [ "$DRY_RUN" = "true" ]; then
        helm_args+=("--dry-run")
        log_info "Running in dry-run mode"
    fi
    
    # Execute deployment
    log_info "Executing Helm deployment..."
    if helm "${helm_args[@]}"; then
        log_success "Helm deployment completed successfully"
        
        if [ "$DRY_RUN" != "true" ]; then
            # Store deployment timestamp
            echo "$(date +%s)" > "/tmp/redpanda-deployment-${RELEASE_NAME}-${NAMESPACE}.timestamp"
        fi
        
        return 0
    else
        log_error "Helm deployment failed"
        return 1
    fi
}

# Monitor deployment progress
monitor_deployment() {
    if [ "$DRY_RUN" = "true" ] || [ "$MONITORING_ENABLED" != "true" ]; then
        log_info "Deployment monitoring skipped"
        return 0
    fi
    
    log_step "Monitoring deployment progress..."
    
    local start_time
    start_time=$(date +%s)
    local timeout_seconds
    timeout_seconds=$(echo "$TIMEOUT" | sed 's/s$//')
    
    while true; do
        local current_time
        current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -gt $timeout_seconds ]; then
            log_error "Deployment monitoring timeout"
            return 1
        fi
        
        # Check pod status
        local pods_json
        pods_json=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json 2>/dev/null || echo '{"items":[]}')
        
        local total_pods ready_pods
        total_pods=$(echo "$pods_json" | jq '.items | length')
        ready_pods=$(echo "$pods_json" | jq '[.items[] | select(.status.conditions[]? | select(.type=="Ready" and .status=="True"))] | length')
        
        if [ "$total_pods" -gt 0 ]; then
            log_info "Deployment progress: $ready_pods/$total_pods pods ready"
            
            if [ "$ready_pods" -eq "$total_pods" ]; then
                log_success "All pods are ready"
                break
            fi
        else
            log_info "Waiting for pods to be created..."
        fi
        
        sleep 10
    done
    
    log_success "Deployment monitoring completed"
    return 0
}

# Run post-deployment validation
run_postflight_checks() {
    if [ "$SKIP_POSTFLIGHT" = "true" ] || [ "$DRY_RUN" = "true" ]; then
        log_info "Post-flight checks skipped"
        return 0
    fi
    
    log_step "Running post-deployment validation..."
    
    local validation_passed=true
    
    # Health check
    local health_script="$CHART_PATH/scripts/health-check.sh"
    if [ -f "$health_script" ]; then
        log_info "Running health check..."
        if "$health_script" --namespace "$NAMESPACE" --release "$RELEASE_NAME" --timeout "$VALIDATION_TIMEOUT"; then
            log_success "Health check passed"
        else
            log_error "Health check failed"
            validation_passed=false
        fi
    else
        log_warning "Health check script not found"
    fi
    
    # End-to-end validation
    local e2e_script="$CHART_PATH/scripts/e2e-validation.sh"
    if [ -f "$e2e_script" ]; then
        log_info "Running end-to-end validation..."
        if "$e2e_script" --namespace "$NAMESPACE" --timeout "$VALIDATION_TIMEOUT"; then
            log_success "End-to-end validation passed"
        else
            log_error "End-to-end validation failed"
            validation_passed=false
        fi
    else
        log_warning "End-to-end validation script not found"
    fi
    
    # Kafka compatibility tests
    local kafka_test_script="$CHART_PATH/scripts/kafka-compatibility-tests.sh"
    if [ -f "$kafka_test_script" ]; then
        log_info "Running Kafka compatibility tests..."
        if "$kafka_test_script" --namespace "$NAMESPACE"; then
            log_success "Kafka compatibility tests passed"
        else
            log_error "Kafka compatibility tests failed"
            validation_passed=false
        fi
    else
        log_warning "Kafka compatibility test script not found"
    fi
    
    if [ "$validation_passed" = true ]; then
        log_success "All post-deployment validations passed"
        return 0
    else
        log_error "Post-deployment validation failed"
        return 1
    fi
}

# Handle deployment failure with rollback
handle_deployment_failure() {
    local failure_stage="$1"
    
    log_error "Deployment failed at stage: $failure_stage"
    
    if [ "$AUTO_ROLLBACK" = "true" ] && [ "$DRY_RUN" != "true" ]; then
        log_warning "Auto-rollback is enabled, attempting rollback..."
        
        local rollback_script="$CHART_PATH/scripts/rollback.sh"
        if [ -f "$rollback_script" ]; then
            if "$rollback_script" --namespace "$NAMESPACE" --release "$RELEASE_NAME" --check --auto-rollback; then
                log_success "Automatic rollback completed successfully"
            else
                log_error "Automatic rollback failed"
                log_error "Manual intervention may be required"
            fi
        else
            log_error "Rollback script not found, manual rollback may be required"
        fi
    else
        log_info "Auto-rollback is disabled or in dry-run mode"
        log_info "Manual rollback may be required if deployment is in inconsistent state"
    fi
}

# Generate comprehensive deployment report
generate_deployment_report() {
    local status="$1"
    local report_file="/tmp/redpanda-deployment-report-$(date +%Y%m%d-%H%M%S).json"
    
    log_step "Generating deployment report..."
    
    local deployment_info="{}"
    
    # Basic deployment information
    deployment_info=$(echo "$deployment_info" | jq --arg status "$status" \
        --arg namespace "$NAMESPACE" \
        --arg release "$RELEASE_NAME" \
        --arg chart_path "$CHART_PATH" \
        --arg values_file "$VALUES_FILE" \
        --arg timestamp "$(date -Iseconds)" \
        --arg version "$SCRIPT_VERSION" \
        '. + {
            "status": $status,
            "namespace": $namespace,
            "release_name": $release,
            "chart_path": $chart_path,
            "values_file": $values_file,
            "timestamp": $timestamp,
            "script_version": $version
        }')
    
    # Add cluster information if not in dry-run
    if [ "$DRY_RUN" != "true" ]; then
        # Helm status
        local helm_status=""
        if helm_status=$(helm status "$RELEASE_NAME" -n "$NAMESPACE" -o json 2>/dev/null); then
            deployment_info=$(echo "$deployment_info" | jq --argjson helm_status "$helm_status" '. + {"helm_status": $helm_status}')
        fi
        
        # Pod status
        local pods_status=""
        if pods_status=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json 2>/dev/null); then
            deployment_info=$(echo "$deployment_info" | jq --argjson pods_status "$pods_status" '. + {"pods_status": $pods_status}')
        fi
        
        # Service status
        local services_status=""
        if services_status=$(kubectl get services -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json 2>/dev/null); then
            deployment_info=$(echo "$deployment_info" | jq --argjson services_status "$services_status" '. + {"services_status": $services_status}')
        fi
    fi
    
    # Write report
    echo "$deployment_info" | jq '.' > "$report_file"
    
    log_success "Deployment report generated: $report_file"
    
    # Also create human-readable summary
    local summary_file="${report_file%.json}.txt"
    {
        echo "Redpanda Deployment Summary"
        echo "=========================="
        echo "Status: $status"
        echo "Timestamp: $(date)"
        echo "Namespace: $NAMESPACE"
        echo "Release: $RELEASE_NAME"
        echo "Chart: $CHART_PATH"
        echo "Values: $VALUES_FILE"
        echo ""
        
        if [ "$status" = "SUCCESS" ]; then
            echo "✅ Deployment completed successfully!"
            echo ""
            echo "Next steps:"
            echo "1. Monitor: kubectl get pods -n $NAMESPACE -w"
            echo "2. Access: kubectl port-forward -n $NAMESPACE svc/redpanda 9092:9092"
            echo "3. Test: $CHART_PATH/scripts/kafka-compatibility-tests.sh -n $NAMESPACE"
        else
            echo "❌ Deployment failed!"
            echo ""
            echo "Troubleshooting:"
            echo "1. Check logs: $LOG_FILE"
            echo "2. Check events: kubectl get events -n $NAMESPACE"
            echo "3. Check pods: kubectl describe pods -n $NAMESPACE"
            echo "4. Consider rollback: $CHART_PATH/scripts/rollback.sh --namespace $NAMESPACE --release $RELEASE_NAME --interactive"
        fi
    } > "$summary_file"
    
    log_info "Deployment summary: $summary_file"
    
    return 0
}

# Main orchestration function
main() {
    init_logging
    
    log_info "Configuration Summary:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Chart Path: $CHART_PATH"
    log_info "  Values File: $VALUES_FILE"
    log_info "  Timeout: $TIMEOUT"
    log_info "  Dry Run: $DRY_RUN"
    log_info "  Auto Rollback: $AUTO_ROLLBACK"
    log_info "  Skip Pre-flight: $SKIP_PREFLIGHT"
    log_info "  Skip Post-flight: $SKIP_POSTFLIGHT"
    log_info "  Monitoring: $MONITORING_ENABLED"
    log_info "  Backup: $BACKUP_ENABLED"
    echo
    
    local deployment_status="FAILED"
    
    # Phase 1: Prerequisites validation
    if ! validate_prerequisites; then
        generate_deployment_report "PREREQUISITES_FAILED"
        exit 1
    fi
    
    # Phase 2: Backup existing deployment
    if ! create_backup; then
        log_warning "Backup failed, continuing with deployment"
    fi
    
    # Phase 3: Pre-flight checks
    if ! run_preflight_checks; then
        handle_deployment_failure "PREFLIGHT"
        generate_deployment_report "PREFLIGHT_FAILED"
        exit 1
    fi
    
    # Phase 4: Execute deployment
    if ! execute_deployment; then
        handle_deployment_failure "DEPLOYMENT"
        generate_deployment_report "DEPLOYMENT_FAILED"
        exit 1
    fi
    
    # Phase 5: Monitor deployment
    if ! monitor_deployment; then
        handle_deployment_failure "MONITORING"
        generate_deployment_report "MONITORING_FAILED"
        exit 1
    fi
    
    # Phase 6: Post-flight validation
    if ! run_postflight_checks; then
        handle_deployment_failure "POSTFLIGHT"
        generate_deployment_report "POSTFLIGHT_FAILED"
        exit 1
    fi
    
    # Success!
    deployment_status="SUCCESS"
    generate_deployment_report "$deployment_status"
    
    log_success "🎉 Automated Redpanda deployment completed successfully!"
    log_info "Log file: $LOG_FILE"
    
    return 0
}

# Parse command line arguments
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
        --validation-timeout)
            VALIDATION_TIMEOUT="$2"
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
        --no-auto-rollback)
            AUTO_ROLLBACK="false"
            shift
            ;;
        --skip-preflight)
            SKIP_PREFLIGHT="true"
            shift
            ;;
        --skip-postflight)
            SKIP_POSTFLIGHT="true"
            shift
            ;;
        --no-monitoring)
            MONITORING_ENABLED="false"
            shift
            ;;
        --no-backup)
            BACKUP_ENABLED="false"
            shift
            ;;
        --log-level)
            LOG_LEVEL="$2"
            shift 2
            ;;
        -h|--help)
            cat << EOF
$SCRIPT_NAME v$SCRIPT_VERSION

USAGE:
    $0 [OPTIONS]

DESCRIPTION:
    Comprehensive automated deployment script for Redpanda on Kubernetes.
    Provides full lifecycle management including validation, deployment,
    monitoring, and rollback capabilities.

OPTIONS:
    -n, --namespace NAMESPACE        Kubernetes namespace (default: redpanda)
    -r, --release RELEASE            Helm release name (default: redpanda)
    -c, --chart CHART                Path to Helm chart (default: ./)
    -f, --values VALUES              Values file name (default: values.yaml)
    -t, --timeout TIMEOUT            Deployment timeout (default: 600s)
        --validation-timeout TIME    Validation timeout in seconds (default: 300)
        --dry-run                    Run in dry-run mode
        --auto-rollback              Enable automatic rollback on failure (default: true)
        --no-auto-rollback           Disable automatic rollback
        --skip-preflight             Skip pre-flight validation checks
        --skip-postflight            Skip post-flight validation checks
        --no-monitoring              Disable deployment progress monitoring
        --no-backup                  Disable backup of existing deployment
        --log-level LEVEL            Set log level (DEBUG, INFO) (default: INFO)
    -h, --help                       Show this help message

EXAMPLES:
    $0                                           # Deploy with all defaults
    $0 --dry-run                                 # Validate without deploying
    $0 -n production -f values-prod.yaml         # Deploy to production
    $0 --no-auto-rollback --skip-preflight      # Deploy without safety features
    $0 --log-level DEBUG                         # Enable debug logging

FEATURES:
    ✅ Comprehensive pre-flight validation
    ✅ Automated backup of existing deployments
    ✅ Real-time deployment monitoring
    ✅ Post-deployment health verification
    ✅ Automatic rollback on failures
    ✅ Detailed logging and reporting
    ✅ Kafka compatibility testing
    ✅ Resource constraint handling

EOF
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Execute main function
main