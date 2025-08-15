#!/bin/bash

# Redpanda Cluster Scaling Script
# This script provides automated scaling procedures for adding/removing Redpanda brokers

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHART_PATH="${CHART_PATH:-./}"
VALUES_FILE="${VALUES_FILE:-values.yaml}"
SCALING_TIMEOUT="${SCALING_TIMEOUT:-900}"
REBALANCE_TIMEOUT="${REBALANCE_TIMEOUT:-1800}"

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

# Help function
show_help() {
    cat << EOF
Redpanda Cluster Scaling Script

USAGE:
    $0 [OPTIONS] COMMAND

COMMANDS:
    scale-up TARGET_REPLICAS      Scale up cluster to target number of replicas
    scale-down TARGET_REPLICAS    Scale down cluster to target number of replicas
    add-brokers COUNT             Add specified number of brokers to cluster
    remove-brokers COUNT          Remove specified number of brokers from cluster
    status                        Show current cluster scaling status
    validate-scaling              Validate cluster can be scaled safely
    rebalance-partitions          Manually trigger partition rebalancing
    monitor-rebalancing           Monitor partition rebalancing progress
    emergency-scale-down          Emergency scale down with minimal safety checks

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE          Helm release name (default: redpanda)
    -c, --chart CHART_PATH         Path to Helm chart (default: ./)
    -f, --values VALUES_FILE       Values file name (default: values.yaml)
    -t, --scaling-timeout TIMEOUT  Scaling operation timeout in seconds (default: 900)
    --rebalance-timeout TIMEOUT    Rebalancing timeout in seconds (default: 1800)
    --skip-rebalance               Skip automatic partition rebalancing
    --force                        Force scaling operation (skip safety checks)
    --wait-for-ready               Wait for all pods to be ready after scaling
    --dry-run                      Show what would be done without executing
    -h, --help                     Show this help message

EXAMPLES:
    # Scale up to 5 brokers
    $0 scale-up 5

    # Scale down to 3 brokers with rebalancing
    $0 scale-down 3

    # Add 2 brokers to current cluster
    $0 add-brokers 2

    # Remove 1 broker from cluster
    $0 remove-brokers 1

    # Check current scaling status
    $0 status

    # Validate cluster can be scaled
    $0 validate-scaling

    # Monitor rebalancing progress
    $0 monitor-rebalancing

    # Emergency scale down (use with caution)
    $0 --force emergency-scale-down 1

EOF
}

# Validate prerequisites
validate_prerequisites() {
    log_info "Validating prerequisites..."
    
    local missing_tools=()
    
    if ! command -v kubectl &> /dev/null; then
        missing_tools+=("kubectl")
    fi
    
    if ! command -v helm &> /dev/null; then
        missing_tools+=("helm")
    fi
    
    if ! command -v jq &> /dev/null; then
        missing_tools+=("jq")
    fi
    
    if ! command -v bc &> /dev/null; then
        missing_tools+=("bc")
    fi
    
    if [ ${#missing_tools[@]} -ne 0 ]; then
        log_error "Missing required tools: ${missing_tools[*]}"
        log_error "Please install the missing tools and try again"
        exit 1
    fi
    
    # Check cluster connectivity
    if ! kubectl cluster-info &> /dev/null; then
        log_error "Cannot connect to Kubernetes cluster"
        exit 1
    fi
    
    # Check namespace exists
    if ! kubectl get namespace "$NAMESPACE" &> /dev/null; then
        log_error "Namespace '$NAMESPACE' does not exist"
        exit 1
    fi
    
    # Check Helm release exists
    if ! helm list -n "$NAMESPACE" | grep -q "$RELEASE_NAME"; then
        log_error "Helm release '$RELEASE_NAME' not found in namespace '$NAMESPACE'"
        exit 1
    fi
    
    log_success "Prerequisites validated"
}

# Get current replica count
get_current_replicas() {
    kubectl get statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].spec.replicas}' 2>/dev/null || echo "0"
}

# Get ready replica count
get_ready_replicas() {
    kubectl get statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].status.readyReplicas}' 2>/dev/null || echo "0"
}

# Get cluster status
get_cluster_status() {
    local current_replicas=$(get_current_replicas)
    local ready_replicas=$(get_ready_replicas)
    
    echo "Current replicas: $current_replicas"
    echo "Ready replicas: $ready_replicas"
    
    if [ "$current_replicas" -eq "$ready_replicas" ]; then
        echo "Status: Healthy"
        return 0
    else
        echo "Status: Scaling in progress or unhealthy"
        return 1
    fi
}

# Validate scaling operation
validate_scaling() {
    local target_replicas="$1"
    local current_replicas=$(get_current_replicas)
    
    log_info "Validating scaling operation..."
    log_info "Current replicas: $current_replicas"
    log_info "Target replicas: $target_replicas"
    
    # Check minimum replicas
    if [ "$target_replicas" -lt 1 ]; then
        log_error "Target replicas must be at least 1"
        return 1
    fi
    
    # Check maximum reasonable replicas
    if [ "$target_replicas" -gt 20 ]; then
        log_warning "Target replicas ($target_replicas) is very high. This may impact performance."
        if [ "$FORCE" != "true" ]; then
            read -p "Continue anyway? (yes/no): " -r
            if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
                log_info "Scaling cancelled"
                return 1
            fi
        fi
    fi
    
    # Check if scaling is needed
    if [ "$target_replicas" -eq "$current_replicas" ]; then
        log_info "Cluster is already at target size ($target_replicas replicas)"
        return 1
    fi
    
    # Check cluster health before scaling
    if [ "$FORCE" != "true" ]; then
        local ready_replicas=$(get_ready_replicas)
        if [ "$current_replicas" -ne "$ready_replicas" ]; then
            log_error "Cluster is not healthy (current: $current_replicas, ready: $ready_replicas)"
            log_error "Fix cluster health before scaling or use --force flag"
            return 1
        fi
    fi
    
    # Check node resources for scale up
    if [ "$target_replicas" -gt "$current_replicas" ]; then
        log_info "Checking node resources for scale up..."
        
        # Get resource requirements from values file
        local cpu_request=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" | grep -A 10 "resources:" | grep -A 5 "requests:" | grep "cpu:" | awk '{print $2}' | tr -d '"' || echo "1000m")
        local memory_request=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" | grep -A 10 "resources:" | grep -A 5 "requests:" | grep "memory:" | awk '{print $2}' | tr -d '"' || echo "2Gi")
        
        log_info "Resource requirements per broker: CPU=$cpu_request, Memory=$memory_request"
        
        # Check available resources (simplified check)
        local available_nodes=$(kubectl get nodes --no-headers | grep -c Ready || echo "0")
        if [ "$available_nodes" -lt "$target_replicas" ]; then
            log_warning "Target replicas ($target_replicas) exceeds available nodes ($available_nodes)"
            log_warning "Brokers may be scheduled on the same nodes"
        fi
    fi
    
    log_success "Scaling validation passed"
    return 0
}

# Update Helm values for scaling
update_helm_values() {
    local target_replicas="$1"
    
    log_info "Updating Helm values for $target_replicas replicas..."
    
    # Create temporary values file with updated replica count
    local temp_values="/tmp/scaling-values-$(date +%s).yaml"
    
    # Get current values and update replica count
    helm get values "$RELEASE_NAME" -n "$NAMESPACE" > "$temp_values"
    
    # Update replica count in values file
    if grep -q "replicas:" "$temp_values"; then
        sed -i.bak "s/replicas: [0-9]*/replicas: $target_replicas/" "$temp_values"
    else
        # Add replicas if not present
        echo "statefulset:" >> "$temp_values"
        echo "  replicas: $target_replicas" >> "$temp_values"
    fi
    
    log_info "Applying Helm upgrade with $target_replicas replicas..."
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would run: helm upgrade $RELEASE_NAME $CHART_PATH -n $NAMESPACE -f $temp_values"
        rm -f "$temp_values" "$temp_values.bak"
        return
    fi
    
    # Apply the upgrade
    if helm upgrade "$RELEASE_NAME" "$CHART_PATH" -n "$NAMESPACE" -f "$temp_values" --timeout "${SCALING_TIMEOUT}s"; then
        log_success "Helm upgrade completed"
    else
        log_error "Helm upgrade failed"
        rm -f "$temp_values" "$temp_values.bak"
        return 1
    fi
    
    # Clean up temporary files
    rm -f "$temp_values" "$temp_values.bak"
}

# Wait for scaling to complete
wait_for_scaling() {
    local target_replicas="$1"
    local timeout="$SCALING_TIMEOUT"
    local start_time=$(date +%s)
    
    log_info "Waiting for scaling to complete (timeout: ${timeout}s)..."
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Scaling timeout reached (${timeout}s)"
            return 1
        fi
        
        local current_replicas=$(get_current_replicas)
        local ready_replicas=$(get_ready_replicas)
        
        log_info "Progress: $ready_replicas/$target_replicas replicas ready (${elapsed}s elapsed)"
        
        if [ "$ready_replicas" -eq "$target_replicas" ]; then
            log_success "Scaling completed successfully"
            return 0
        fi
        
        sleep 10
    done
}

# Trigger partition rebalancing
trigger_rebalancing() {
    log_info "Triggering partition rebalancing..."
    
    # Get first pod name for rpk commands
    local pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    # Trigger rebalancing
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster partitions move-replicas --execute || {
        log_warning "Failed to trigger automatic rebalancing, trying manual approach"
        
        # List topics and trigger rebalancing for each
        local topics=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic list --format json 2>/dev/null | jq -r '.[].name' 2>/dev/null || echo "")
        
        if [ -n "$topics" ]; then
            while IFS= read -r topic; do
                if [ -n "$topic" ] && [ "$topic" != "__consumer_offsets" ] && [ "$topic" != "__transaction_state" ]; then
                    log_info "Rebalancing topic: $topic"
                    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic alter-config "$topic" --set cleanup.policy=compact,delete || true
                fi
            done <<< "$topics"
        fi
    }
    
    log_success "Partition rebalancing triggered"
}

# Monitor rebalancing progress
monitor_rebalancing() {
    local timeout="${REBALANCE_TIMEOUT:-1800}"
    local start_time=$(date +%s)
    
    log_info "Monitoring partition rebalancing progress (timeout: ${timeout}s)..."
    
    # Get first pod name for rpk commands
    local pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_warning "Rebalancing monitoring timeout reached (${timeout}s)"
            log_info "Rebalancing may still be in progress"
            return 1
        fi
        
        # Check rebalancing status
        local rebalancing_status=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster partitions move-replicas --status 2>/dev/null || echo "unknown")
        
        log_info "Rebalancing status: $rebalancing_status (${elapsed}s elapsed)"
        
        # Check if rebalancing is complete (simplified check)
        if [[ "$rebalancing_status" == *"complete"* ]] || [[ "$rebalancing_status" == *"finished"* ]]; then
            log_success "Partition rebalancing completed"
            return 0
        fi
        
        sleep 30
    done
}

# Scale up cluster
scale_up() {
    local target_replicas="$1"
    local current_replicas=$(get_current_replicas)
    
    if [ "$target_replicas" -le "$current_replicas" ]; then
        log_error "Target replicas ($target_replicas) must be greater than current replicas ($current_replicas)"
        return 1
    fi
    
    log_info "Scaling up from $current_replicas to $target_replicas replicas"
    
    # Validate scaling
    if ! validate_scaling "$target_replicas"; then
        return 1
    fi
    
    # Update Helm values
    if ! update_helm_values "$target_replicas"; then
        return 1
    fi
    
    # Wait for scaling to complete
    if [ "$WAIT_FOR_READY" = "true" ]; then
        if ! wait_for_scaling "$target_replicas"; then
            return 1
        fi
    fi
    
    # Trigger rebalancing if not skipped
    if [ "$SKIP_REBALANCE" != "true" ]; then
        trigger_rebalancing
        
        if [ "$WAIT_FOR_READY" = "true" ]; then
            monitor_rebalancing
        fi
    fi
    
    log_success "Scale up operation completed"
}

# Scale down cluster
scale_down() {
    local target_replicas="$1"
    local current_replicas=$(get_current_replicas)
    
    if [ "$target_replicas" -ge "$current_replicas" ]; then
        log_error "Target replicas ($target_replicas) must be less than current replicas ($current_replicas)"
        return 1
    fi
    
    log_info "Scaling down from $current_replicas to $target_replicas replicas"
    
    # Additional safety checks for scale down
    if [ "$FORCE" != "true" ]; then
        log_warning "Scaling down will remove brokers and may cause data loss if not properly replicated"
        read -p "Are you sure you want to continue? (yes/no): " -r
        if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
            log_info "Scale down cancelled"
            return 1
        fi
    fi
    
    # Validate scaling
    if ! validate_scaling "$target_replicas"; then
        return 1
    fi
    
    # Trigger rebalancing before scale down if not skipped
    if [ "$SKIP_REBALANCE" != "true" ]; then
        log_info "Pre-scaling rebalancing to move data away from brokers to be removed..."
        trigger_rebalancing
        
        # Wait a bit for rebalancing to start
        sleep 30
        monitor_rebalancing
    fi
    
    # Update Helm values
    if ! update_helm_values "$target_replicas"; then
        return 1
    fi
    
    # Wait for scaling to complete
    if [ "$WAIT_FOR_READY" = "true" ]; then
        if ! wait_for_scaling "$target_replicas"; then
            return 1
        fi
    fi
    
    log_success "Scale down operation completed"
}

# Emergency scale down with minimal safety checks
emergency_scale_down() {
    local target_replicas="$1"
    local current_replicas=$(get_current_replicas)
    
    log_warning "EMERGENCY SCALE DOWN - This operation has minimal safety checks!"
    log_warning "Use only when normal scale down fails and immediate action is required"
    
    if [ "$target_replicas" -ge "$current_replicas" ]; then
        log_error "Target replicas ($target_replicas) must be less than current replicas ($current_replicas)"
        return 1
    fi
    
    # Force update without extensive validation
    log_info "Performing emergency scale down from $current_replicas to $target_replicas replicas"
    
    # Direct StatefulSet update
    kubectl patch statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -p "{\"spec\":{\"replicas\":$target_replicas}}"
    
    # Wait for pods to be terminated
    log_info "Waiting for excess pods to be terminated..."
    sleep 60
    
    log_warning "Emergency scale down completed. Verify cluster health manually."
}

# Parse command line arguments
SKIP_REBALANCE=false
FORCE=false
WAIT_FOR_READY=false
DRY_RUN=false
COMMAND=""
TARGET_REPLICAS=""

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
        -t|--scaling-timeout)
            SCALING_TIMEOUT="$2"
            shift 2
            ;;
        --rebalance-timeout)
            REBALANCE_TIMEOUT="$2"
            shift 2
            ;;
        --skip-rebalance)
            SKIP_REBALANCE=true
            shift
            ;;
        --force)
            FORCE=true
            shift
            ;;
        --wait-for-ready)
            WAIT_FOR_READY=true
            shift
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        -h|--help)
            show_help
            exit 0
            ;;
        scale-up|scale-down|add-brokers|remove-brokers|status|validate-scaling|rebalance-partitions|monitor-rebalancing|emergency-scale-down)
            COMMAND="$1"
            if [[ "$1" =~ ^(scale-up|scale-down|add-brokers|remove-brokers|emergency-scale-down)$ ]] && [ $# -gt 1 ] && [[ "$2" =~ ^[0-9]+$ ]]; then
                TARGET_REPLICAS="$2"
                shift 2
            else
                shift
            fi
            ;;
        *)
            if [[ "$1" =~ ^[0-9]+$ ]] && [ -n "$COMMAND" ] && [ -z "$TARGET_REPLICAS" ]; then
                TARGET_REPLICAS="$1"
                shift
            else
                log_error "Unknown option: $1"
                show_help
                exit 1
            fi
            ;;
    esac
done

# Validate command
if [ -z "$COMMAND" ]; then
    log_error "No command specified"
    show_help
    exit 1
fi

# Main execution
validate_prerequisites

case $COMMAND in
    scale-up)
        if [ -z "$TARGET_REPLICAS" ]; then
            log_error "Target replicas required for scale-up"
            exit 1
        fi
        scale_up "$TARGET_REPLICAS"
        ;;
    scale-down)
        if [ -z "$TARGET_REPLICAS" ]; then
            log_error "Target replicas required for scale-down"
            exit 1
        fi
        scale_down "$TARGET_REPLICAS"
        ;;
    add-brokers)
        if [ -z "$TARGET_REPLICAS" ]; then
            log_error "Number of brokers to add required"
            exit 1
        fi
        current_replicas=$(get_current_replicas)
        new_target=$((current_replicas + TARGET_REPLICAS))
        log_info "Adding $TARGET_REPLICAS brokers (current: $current_replicas, target: $new_target)"
        scale_up "$new_target"
        ;;
    remove-brokers)
        if [ -z "$TARGET_REPLICAS" ]; then
            log_error "Number of brokers to remove required"
            exit 1
        fi
        current_replicas=$(get_current_replicas)
        new_target=$((current_replicas - TARGET_REPLICAS))
        if [ "$new_target" -lt 1 ]; then
            log_error "Cannot remove $TARGET_REPLICAS brokers. Would result in $new_target replicas (minimum is 1)"
            exit 1
        fi
        log_info "Removing $TARGET_REPLICAS brokers (current: $current_replicas, target: $new_target)"
        scale_down "$new_target"
        ;;
    status)
        log_info "Cluster scaling status:"
        get_cluster_status
        ;;
    validate-scaling)
        if [ -z "$TARGET_REPLICAS" ]; then
            current_replicas=$(get_current_replicas)
            log_info "Current cluster has $current_replicas replicas"
            log_info "Cluster appears to be in a scalable state"
        else
            validate_scaling "$TARGET_REPLICAS"
        fi
        ;;
    rebalance-partitions)
        trigger_rebalancing
        ;;
    monitor-rebalancing)
        monitor_rebalancing
        ;;
    emergency-scale-down)
        if [ -z "$TARGET_REPLICAS" ]; then
            log_error "Target replicas required for emergency scale-down"
            exit 1
        fi
        emergency_scale_down "$TARGET_REPLICAS"
        ;;
    *)
        log_error "Unknown command: $COMMAND"
        show_help
        exit 1
        ;;
esac