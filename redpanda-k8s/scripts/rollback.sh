#!/bin/bash

# Redpanda Rollback Automation Script
# This script handles rollback operations for failed Redpanda deployments

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
ROLLBACK_TIMEOUT="${ROLLBACK_TIMEOUT:-600s}"
HEALTH_CHECK_TIMEOUT="${HEALTH_CHECK_TIMEOUT:-300}"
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

# Check if Helm release exists
check_release_exists() {
    log_info "Checking if Helm release exists..."
    
    if helm status "$RELEASE_NAME" -n "$NAMESPACE" &> /dev/null; then
        log_success "Helm release '$RELEASE_NAME' found in namespace '$NAMESPACE'"
        return 0
    else
        log_error "Helm release '$RELEASE_NAME' not found in namespace '$NAMESPACE'"
        return 1
    fi
}

# Get release history
get_release_history() {
    log_info "Getting release history..."
    
    local history
    if history=$(helm history "$RELEASE_NAME" -n "$NAMESPACE" --output json); then
        echo "$history"
        return 0
    else
        log_error "Failed to get release history"
        return 1
    fi
}

# Show release history in human-readable format
show_release_history() {
    log_info "Release history for '$RELEASE_NAME':"
    
    local history
    if history=$(get_release_history); then
        echo "$history" | jq -r '.[] | "\(.revision)\t\(.updated)\t\(.status)\t\(.chart)\t\(.description)"' | \
        while IFS=$'\t' read -r revision updated status chart description; do
            local status_color=""
            case "$status" in
                "deployed") status_color="$GREEN" ;;
                "failed") status_color="$RED" ;;
                "pending-*") status_color="$YELLOW" ;;
                *) status_color="$NC" ;;
            esac
            
            echo -e "  Revision $revision: ${status_color}$status${NC} ($chart) - $updated"
            echo -e "    Description: $description"
        done
        return 0
    else
        return 1
    fi
}

# Get current revision
get_current_revision() {
    local history
    if history=$(get_release_history); then
        echo "$history" | jq -r 'max_by(.revision) | .revision'
        return 0
    else
        return 1
    fi
}

# Get last successful revision
get_last_successful_revision() {
    local history
    if history=$(get_release_history); then
        local last_successful
        last_successful=$(echo "$history" | jq -r '[.[] | select(.status == "deployed")] | max_by(.revision) | .revision // empty')
        
        if [ -n "$last_successful" ]; then
            echo "$last_successful"
            return 0
        else
            log_warning "No successful deployment found in history"
            return 1
        fi
    else
        return 1
    fi
}

# Check deployment health
check_deployment_health() {
    log_info "Checking deployment health..."
    
    # Check if pods are ready
    local pods_json
    pods_json=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json)
    
    local total_pods ready_pods
    total_pods=$(echo "$pods_json" | jq '.items | length')
    ready_pods=$(echo "$pods_json" | jq '[.items[] | select(.status.conditions[]? | select(.type=="Ready" and .status=="True"))] | length')
    
    log_info "Pods status: $ready_pods/$total_pods ready"
    
    if [ "$total_pods" -eq 0 ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    if [ "$ready_pods" -ne "$total_pods" ]; then
        log_error "Not all pods are ready"
        return 1
    fi
    
    # Check if we can connect to Redpanda
    local pod_name
    pod_name=$(echo "$pods_json" | jq -r '.items[0].metadata.name')
    
    if [ -n "$pod_name" ]; then
        log_info "Testing connectivity to Redpanda..."
        if kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 10 rpk cluster info --brokers localhost:9092 &> /dev/null; then
            log_success "Redpanda is responding correctly"
            return 0
        else
            log_error "Redpanda is not responding correctly"
            return 1
        fi
    else
        log_error "No pod available for connectivity testing"
        return 1
    fi
}

# Wait for deployment to stabilize
wait_for_deployment() {
    log_info "Waiting for deployment to stabilize..."
    
    local start_time
    start_time=$(date +%s)
    local timeout_seconds
    timeout_seconds=$(echo "$HEALTH_CHECK_TIMEOUT" | sed 's/s$//')
    
    while true; do
        local current_time
        current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -gt $timeout_seconds ]; then
            log_error "Timeout waiting for deployment to stabilize"
            return 1
        fi
        
        if check_deployment_health; then
            log_success "Deployment is stable and healthy"
            return 0
        fi
        
        log_info "Deployment not yet stable, waiting..."
        sleep 10
    done
}

# Perform rollback to specific revision
perform_rollback() {
    local target_revision="$1"
    
    log_info "Rolling back to revision $target_revision..."
    
    if helm rollback "$RELEASE_NAME" "$target_revision" -n "$NAMESPACE" --timeout "$ROLLBACK_TIMEOUT" --wait; then
        log_success "Rollback to revision $target_revision completed"
        return 0
    else
        log_error "Rollback to revision $target_revision failed"
        return 1
    fi
}

# Create backup of current state before rollback
create_backup() {
    log_info "Creating backup of current state..."
    
    local backup_dir="/tmp/redpanda-backup-$(date +%Y%m%d-%H%M%S)"
    mkdir -p "$backup_dir"
    
    # Backup Helm values
    if helm get values "$RELEASE_NAME" -n "$NAMESPACE" > "$backup_dir/values.yaml"; then
        log_success "Helm values backed up to $backup_dir/values.yaml"
    else
        log_warning "Failed to backup Helm values"
    fi
    
    # Backup Kubernetes resources
    kubectl get all -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_dir/resources.yaml" 2>/dev/null || true
    kubectl get pvc -n "$NAMESPACE" -o yaml > "$backup_dir/pvcs.yaml" 2>/dev/null || true
    kubectl get configmap -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_dir/configmaps.yaml" 2>/dev/null || true
    kubectl get secret -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_dir/secrets.yaml" 2>/dev/null || true
    
    log_success "Kubernetes resources backed up to $backup_dir/"
    echo "$backup_dir"
}

# Interactive rollback selection
interactive_rollback() {
    log_info "Interactive rollback mode"
    
    if ! show_release_history; then
        log_error "Cannot show release history"
        return 1
    fi
    
    echo
    read -p "Enter the revision number to rollback to (or 'cancel' to abort): " target_revision
    
    if [ "$target_revision" = "cancel" ]; then
        log_info "Rollback cancelled by user"
        return 0
    fi
    
    if ! [[ "$target_revision" =~ ^[0-9]+$ ]]; then
        log_error "Invalid revision number: $target_revision"
        return 1
    fi
    
    # Verify the revision exists
    local history
    if history=$(get_release_history); then
        local revision_exists
        revision_exists=$(echo "$history" | jq -r --arg rev "$target_revision" '.[] | select(.revision == ($rev | tonumber)) | .revision // empty')
        
        if [ -z "$revision_exists" ]; then
            log_error "Revision $target_revision does not exist"
            return 1
        fi
    else
        return 1
    fi
    
    # Confirm rollback
    echo
    log_warning "This will rollback the release '$RELEASE_NAME' to revision $target_revision"
    read -p "Are you sure you want to proceed? (yes/no): " confirm
    
    if [ "$confirm" != "yes" ]; then
        log_info "Rollback cancelled by user"
        return 0
    fi
    
    # Create backup
    local backup_dir
    backup_dir=$(create_backup)
    
    # Perform rollback
    if perform_rollback "$target_revision"; then
        log_info "Waiting for rollback to complete..."
        if wait_for_deployment; then
            log_success "Rollback completed successfully!"
            log_info "Backup created at: $backup_dir"
            return 0
        else
            log_error "Rollback completed but deployment is not healthy"
            return 1
        fi
    else
        return 1
    fi
}

# Automatic rollback to last successful revision
automatic_rollback() {
    log_info "Automatic rollback mode"
    
    local last_successful
    if last_successful=$(get_last_successful_revision); then
        log_info "Last successful revision: $last_successful"
        
        local current_revision
        if current_revision=$(get_current_revision); then
            log_info "Current revision: $current_revision"
            
            if [ "$current_revision" -eq "$last_successful" ]; then
                log_warning "Current revision is already the last successful revision"
                log_info "Checking if deployment is actually healthy..."
                
                if check_deployment_health; then
                    log_success "Deployment is healthy, no rollback needed"
                    return 0
                else
                    log_error "Deployment is not healthy but already at last successful revision"
                    log_error "Manual intervention may be required"
                    return 1
                fi
            fi
        else
            return 1
        fi
        
        # Create backup
        local backup_dir
        backup_dir=$(create_backup)
        
        # Perform rollback
        if perform_rollback "$last_successful"; then
            log_info "Waiting for rollback to complete..."
            if wait_for_deployment; then
                log_success "Automatic rollback completed successfully!"
                log_info "Rolled back from revision $current_revision to revision $last_successful"
                log_info "Backup created at: $backup_dir"
                return 0
            else
                log_error "Rollback completed but deployment is not healthy"
                return 1
            fi
        else
            return 1
        fi
    else
        log_error "Cannot perform automatic rollback: no successful revision found"
        return 1
    fi
}

# Check for failed deployment and trigger rollback if needed
check_and_rollback() {
    log_info "Checking deployment status and triggering rollback if needed..."
    
    # Check current deployment health
    if check_deployment_health; then
        log_success "Current deployment is healthy, no rollback needed"
        return 0
    fi
    
    log_warning "Current deployment is not healthy"
    
    if [ "$AUTO_ROLLBACK" = "true" ]; then
        log_info "Auto-rollback is enabled, performing automatic rollback..."
        automatic_rollback
    else
        log_info "Auto-rollback is disabled, manual intervention required"
        log_info "Run with --auto-rollback to enable automatic rollback"
        log_info "Or run with --interactive for interactive rollback"
        return 1
    fi
}

# Show current status
show_status() {
    log_info "Current Redpanda deployment status:"
    
    # Show Helm status
    log_info "Helm release status:"
    helm status "$RELEASE_NAME" -n "$NAMESPACE" || true
    echo
    
    # Show pod status
    log_info "Pod status:"
    kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide || true
    echo
    
    # Show recent events
    log_info "Recent events:"
    kubectl get events -n "$NAMESPACE" --sort-by='.lastTimestamp' | tail -10 || true
    echo
    
    # Check health
    if check_deployment_health; then
        log_success "Deployment is healthy"
    else
        log_error "Deployment is not healthy"
    fi
}

# Main function
main() {
    log_info "Redpanda Rollback Automation"
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Rollback Timeout: $ROLLBACK_TIMEOUT"
    log_info "  Health Check Timeout: $HEALTH_CHECK_TIMEOUT"
    log_info "  Auto Rollback: $AUTO_ROLLBACK"
    echo
    
    # Check if release exists
    if ! check_release_exists; then
        exit 1
    fi
    
    # Handle different modes based on arguments
    if [ "${1:-}" = "status" ]; then
        show_status
    elif [ "${1:-}" = "history" ]; then
        show_release_history
    elif [ "${1:-}" = "interactive" ]; then
        interactive_rollback
    elif [ "${1:-}" = "auto" ]; then
        automatic_rollback
    elif [ "${1:-}" = "check" ]; then
        check_and_rollback
    else
        log_error "Invalid command. Use: status, history, interactive, auto, or check"
        exit 1
    fi
}

# Handle script arguments
COMMAND=""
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
        --rollback-timeout)
            ROLLBACK_TIMEOUT="$2"
            shift 2
            ;;
        --health-timeout)
            HEALTH_CHECK_TIMEOUT="$2"
            shift 2
            ;;
        --auto-rollback)
            AUTO_ROLLBACK="true"
            shift
            ;;
        --interactive)
            COMMAND="interactive"
            shift
            ;;
        --status)
            COMMAND="status"
            shift
            ;;
        --history)
            COMMAND="history"
            shift
            ;;
        --auto)
            COMMAND="auto"
            shift
            ;;
        --check)
            COMMAND="check"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS] [COMMAND]"
            echo ""
            echo "Commands:"
            echo "  --status                     Show current deployment status"
            echo "  --history                    Show release history"
            echo "  --interactive                Interactive rollback mode"
            echo "  --auto                       Automatic rollback to last successful revision"
            echo "  --check                      Check deployment and rollback if needed"
            echo ""
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo "      --rollback-timeout TIME  Rollback timeout (default: 600s)"
            echo "      --health-timeout TIME    Health check timeout (default: 300)"
            echo "      --auto-rollback          Enable automatic rollback for --check command"
            echo "  -h, --help                   Show this help message"
            echo ""
            echo "Examples:"
            echo "  $0 --status                  # Show current status"
            echo "  $0 --interactive             # Interactive rollback"
            echo "  $0 --auto                    # Automatic rollback"
            echo "  $0 --check --auto-rollback   # Check and auto-rollback if needed"
            exit 0
            ;;
        *)
            if [ -z "$COMMAND" ]; then
                COMMAND="$1"
            else
                log_error "Unknown option: $1"
                exit 1
            fi
            shift
            ;;
    esac
done

# Set default command if none specified
if [ -z "$COMMAND" ]; then
    COMMAND="status"
fi

# Check if required tools are available
if ! command -v kubectl &> /dev/null; then
    log_error "kubectl is not installed or not in PATH"
    exit 1
fi

if ! command -v helm &> /dev/null; then
    log_error "helm is not installed or not in PATH"
    exit 1
fi

if ! command -v jq &> /dev/null; then
    log_error "jq is not installed or not in PATH"
    exit 1
fi

# Run main function with command
main "$COMMAND"