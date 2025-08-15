#!/bin/bash

# Chaos Engineering Script for Redpanda High Availability Testing
# This script simulates various failure scenarios to test cluster resilience

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHAOS_DURATION="${CHAOS_DURATION:-60}"
RECOVERY_TIMEOUT="${RECOVERY_TIMEOUT:-300}"
REPORT_FILE="/tmp/chaos-engineering-report-$(date +%Y%m%d-%H%M%S).txt"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

# Logging functions
log_info() {
    echo -e "${BLUE}[INFO]${NC} $1" | tee -a "$REPORT_FILE"
}

log_success() {
    echo -e "${GREEN}[SUCCESS]${NC} $1" | tee -a "$REPORT_FILE"
}

log_warning() {
    echo -e "${YELLOW}[WARNING]${NC} $1" | tee -a "$REPORT_FILE"
}

log_error() {
    echo -e "${RED}[ERROR]${NC} $1" | tee -a "$REPORT_FILE"
}

# Usage function
usage() {
    cat << EOF
Usage: $0 [OPTIONS] COMMAND

Chaos Engineering Script for Redpanda High Availability Testing

COMMANDS:
    single-broker-failure    Simulate single broker pod failure
    multiple-broker-failure  Simulate multiple broker failures
    node-failure            Simulate node failure (drain node)
    network-partition       Simulate network partition between brokers
    storage-failure         Simulate storage failure
    rolling-chaos           Run multiple chaos scenarios sequentially
    all-scenarios           Run all chaos scenarios with recovery validation

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE_NAME      Helm release name (default: redpanda)
    -d, --duration SECONDS          Chaos duration in seconds (default: 60)
    -t, --recovery-timeout SECONDS  Recovery timeout in seconds (default: 300)
    -h, --help                      Show this help message

EXAMPLES:
    # Simulate single broker failure
    $0 single-broker-failure

    # Simulate multiple broker failures with custom duration
    $0 --duration 120 multiple-broker-failure

    # Run all chaos scenarios
    $0 all-scenarios

    # Simulate node failure in specific namespace
    $0 --namespace my-redpanda node-failure

EOF
}

# Prerequisites check
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    local missing_tools=()
    
    if ! command -v kubectl &> /dev/null; then
        missing_tools+=("kubectl")
    fi
    
    if ! command -v jq &> /dev/null; then
        missing_tools+=("jq")
    fi
    
    if [ ${#missing_tools[@]} -ne 0 ]; then
        log_error "Missing required tools: ${missing_tools[*]}"
        log_error "Please install missing tools and try again"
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
    
    log_success "Prerequisites check passed"
}

# Get broker pods
get_broker_pods() {
    kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].metadata.name}' | tr ' ' '\n'
}

# Get broker nodes
get_broker_nodes() {
    kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].spec.nodeName}' | tr ' ' '\n' | sort -u
}

# Wait for cluster recovery
wait_for_recovery() {
    local timeout=$1
    local start_time=$(date +%s)
    
    log_info "Waiting for cluster recovery (timeout: ${timeout}s)..."
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Recovery timeout reached (${timeout}s)"
            return 1
        fi
        
        # Check if all expected pods are ready
        local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.conditions[?(@.type=="Ready")].status=="True")].metadata.name}' | wc -w)
        local total_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].metadata.name}' | wc -w)
        
        if [ "$ready_pods" -eq "$total_pods" ] && [ "$total_pods" -gt 0 ]; then
            log_success "Cluster recovery completed - all $total_pods pods are ready"
            return 0
        fi
        
        log_info "Recovery in progress: $ready_pods/$total_pods pods ready (${elapsed}s elapsed)"
        sleep 10
    done
}

# Test cluster functionality
test_cluster_functionality() {
    log_info "Testing cluster functionality..."
    
    # Create a test topic
    local test_topic="chaos-test-$(date +%s)"
    local test_pod=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$test_pod" ]; then
        log_error "No Redpanda pods found for functionality test"
        return 1
    fi
    
    # Create topic
    if kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic create "$test_topic" --brokers localhost:9092 &> /dev/null; then
        log_success "Topic creation successful"
    else
        log_error "Topic creation failed"
        return 1
    fi
    
    # Test produce/consume
    local test_message="chaos-test-message-$(date +%s)"
    
    # Produce message
    if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$test_pod" -- rpk topic produce "$test_topic" --brokers localhost:9092 &> /dev/null; then
        log_success "Message production successful"
    else
        log_error "Message production failed"
        kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic delete "$test_topic" --brokers localhost:9092 &> /dev/null || true
        return 1
    fi
    
    # Consume message
    local consumed_message
    consumed_message=$(kubectl exec -n "$NAMESPACE" "$test_pod" -- timeout 10 rpk topic consume "$test_topic" --brokers localhost:9092 --num 1 --format '%v' 2>/dev/null | head -1 || echo "")
    
    if [ "$consumed_message" = "$test_message" ]; then
        log_success "Message consumption successful"
    else
        log_error "Message consumption failed - expected: '$test_message', got: '$consumed_message'"
        kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic delete "$test_topic" --brokers localhost:9092 &> /dev/null || true
        return 1
    fi
    
    # Cleanup
    kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic delete "$test_topic" --brokers localhost:9092 &> /dev/null || true
    
    log_success "Cluster functionality test passed"
    return 0
}

# Single broker failure simulation
simulate_single_broker_failure() {
    log_info "=== Single Broker Failure Simulation ==="
    
    local pods=($(get_broker_pods))
    if [ ${#pods[@]} -eq 0 ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local target_pod=${pods[0]}
    log_info "Targeting pod: $target_pod"
    
    # Record initial state
    log_info "Initial cluster state:"
    kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" | tee -a "$REPORT_FILE"
    
    # Delete the pod
    log_info "Deleting pod $target_pod..."
    kubectl delete pod -n "$NAMESPACE" "$target_pod" --grace-period=0 --force
    
    # Wait for chaos duration
    log_info "Chaos duration: ${CHAOS_DURATION}s"
    sleep "$CHAOS_DURATION"
    
    # Wait for recovery
    if wait_for_recovery "$RECOVERY_TIMEOUT"; then
        log_success "Single broker failure recovery successful"
        
        # Test functionality
        if test_cluster_functionality; then
            log_success "Single broker failure simulation completed successfully"
            return 0
        else
            log_error "Cluster functionality test failed after recovery"
            return 1
        fi
    else
        log_error "Single broker failure recovery failed"
        return 1
    fi
}

# Multiple broker failure simulation
simulate_multiple_broker_failure() {
    log_info "=== Multiple Broker Failure Simulation ==="
    
    local pods=($(get_broker_pods))
    if [ ${#pods[@]} -lt 2 ]; then
        log_error "Need at least 2 Redpanda pods for multiple broker failure test"
        return 1
    fi
    
    # Target half of the brokers (but leave at least one)
    local target_count=$((${#pods[@]} / 2))
    if [ $target_count -eq 0 ]; then
        target_count=1
    fi
    
    log_info "Targeting $target_count out of ${#pods[@]} brokers"
    
    # Record initial state
    log_info "Initial cluster state:"
    kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" | tee -a "$REPORT_FILE"
    
    # Delete multiple pods
    for ((i=0; i<target_count; i++)); do
        local target_pod=${pods[$i]}
        log_info "Deleting pod $target_pod..."
        kubectl delete pod -n "$NAMESPACE" "$target_pod" --grace-period=0 --force &
    done
    
    # Wait for all deletions to complete
    wait
    
    # Wait for chaos duration
    log_info "Chaos duration: ${CHAOS_DURATION}s"
    sleep "$CHAOS_DURATION"
    
    # Wait for recovery
    if wait_for_recovery "$RECOVERY_TIMEOUT"; then
        log_success "Multiple broker failure recovery successful"
        
        # Test functionality
        if test_cluster_functionality; then
            log_success "Multiple broker failure simulation completed successfully"
            return 0
        else
            log_error "Cluster functionality test failed after recovery"
            return 1
        fi
    else
        log_error "Multiple broker failure recovery failed"
        return 1
    fi
}

# Node failure simulation (drain node)
simulate_node_failure() {
    log_info "=== Node Failure Simulation ==="
    
    local nodes=($(get_broker_nodes))
    if [ ${#nodes[@]} -eq 0 ]; then
        log_error "No nodes with Redpanda pods found"
        return 1
    fi
    
    # Target the first node with Redpanda pods
    local target_node=${nodes[0]}
    log_info "Targeting node: $target_node"
    
    # Record initial state
    log_info "Initial cluster state:"
    kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o wide | tee -a "$REPORT_FILE"
    
    # Cordon and drain the node
    log_info "Cordoning node $target_node..."
    kubectl cordon "$target_node"
    
    log_info "Draining node $target_node..."
    kubectl drain "$target_node" --ignore-daemonsets --delete-emptydir-data --force --grace-period=0 &
    
    # Wait for chaos duration
    log_info "Chaos duration: ${CHAOS_DURATION}s"
    sleep "$CHAOS_DURATION"
    
    # Uncordon the node
    log_info "Uncordoning node $target_node..."
    kubectl uncordon "$target_node"
    
    # Wait for recovery
    if wait_for_recovery "$RECOVERY_TIMEOUT"; then
        log_success "Node failure recovery successful"
        
        # Test functionality
        if test_cluster_functionality; then
            log_success "Node failure simulation completed successfully"
            return 0
        else
            log_error "Cluster functionality test failed after recovery"
            return 1
        fi
    else
        log_error "Node failure recovery failed"
        return 1
    fi
}

# Network partition simulation
simulate_network_partition() {
    log_info "=== Network Partition Simulation ==="
    log_warning "Network partition simulation requires network policy support"
    log_warning "This is a simplified simulation using pod deletion"
    
    # For now, simulate network partition by temporarily isolating a broker
    # In a real environment, this would use network policies or iptables rules
    simulate_single_broker_failure
}

# Storage failure simulation
simulate_storage_failure() {
    log_info "=== Storage Failure Simulation ==="
    log_warning "Storage failure simulation is limited in this environment"
    log_warning "This simulates storage issues by forcing pod restarts"
    
    # Simulate storage issues by deleting and recreating pods
    # This forces them to remount storage and tests persistence
    simulate_multiple_broker_failure
}

# Rolling chaos - run multiple scenarios
rolling_chaos() {
    log_info "=== Rolling Chaos Testing ==="
    
    local scenarios=("single-broker-failure" "multiple-broker-failure" "node-failure")
    local failed_scenarios=()
    
    for scenario in "${scenarios[@]}"; do
        log_info "Starting scenario: $scenario"
        
        case $scenario in
            "single-broker-failure")
                if ! simulate_single_broker_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
            "multiple-broker-failure")
                if ! simulate_multiple_broker_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
            "node-failure")
                if ! simulate_node_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
        esac
        
        # Wait between scenarios
        if [ "$scenario" != "${scenarios[-1]}" ]; then
            log_info "Waiting 30s before next scenario..."
            sleep 30
        fi
    done
    
    # Report results
    if [ ${#failed_scenarios[@]} -eq 0 ]; then
        log_success "All rolling chaos scenarios completed successfully"
        return 0
    else
        log_error "Failed scenarios: ${failed_scenarios[*]}"
        return 1
    fi
}

# Run all scenarios
all_scenarios() {
    log_info "=== Running All Chaos Scenarios ==="
    
    local scenarios=("single-broker-failure" "multiple-broker-failure" "node-failure" "network-partition" "storage-failure")
    local failed_scenarios=()
    local start_time=$(date +%s)
    
    for scenario in "${scenarios[@]}"; do
        log_info "Starting scenario: $scenario"
        
        case $scenario in
            "single-broker-failure")
                if ! simulate_single_broker_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
            "multiple-broker-failure")
                if ! simulate_multiple_broker_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
            "node-failure")
                if ! simulate_node_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
            "network-partition")
                if ! simulate_network_partition; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
            "storage-failure")
                if ! simulate_storage_failure; then
                    failed_scenarios+=("$scenario")
                fi
                ;;
        esac
        
        # Wait between scenarios
        if [ "$scenario" != "${scenarios[-1]}" ]; then
            log_info "Waiting 60s before next scenario..."
            sleep 60
        fi
    done
    
    local end_time=$(date +%s)
    local total_time=$((end_time - start_time))
    
    # Final report
    log_info "=== Chaos Engineering Test Summary ==="
    log_info "Total execution time: ${total_time}s"
    log_info "Total scenarios: ${#scenarios[@]}"
    log_info "Failed scenarios: ${#failed_scenarios[@]}"
    
    if [ ${#failed_scenarios[@]} -eq 0 ]; then
        log_success "All chaos engineering scenarios completed successfully"
        log_info "Report saved to: $REPORT_FILE"
        return 0
    else
        log_error "Failed scenarios: ${failed_scenarios[*]}"
        log_info "Report saved to: $REPORT_FILE"
        return 1
    fi
}

# Main function
main() {
    # Initialize report file
    echo "Chaos Engineering Report - $(date)" > "$REPORT_FILE"
    echo "Namespace: $NAMESPACE" >> "$REPORT_FILE"
    echo "Release: $RELEASE_NAME" >> "$REPORT_FILE"
    echo "Chaos Duration: ${CHAOS_DURATION}s" >> "$REPORT_FILE"
    echo "Recovery Timeout: ${RECOVERY_TIMEOUT}s" >> "$REPORT_FILE"
    echo "========================================" >> "$REPORT_FILE"
    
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
            -d|--duration)
                CHAOS_DURATION="$2"
                shift 2
                ;;
            -t|--recovery-timeout)
                RECOVERY_TIMEOUT="$2"
                shift 2
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            single-broker-failure|multiple-broker-failure|node-failure|network-partition|storage-failure|rolling-chaos|all-scenarios)
                COMMAND="$1"
                shift
                ;;
            *)
                log_error "Unknown option: $1"
                usage
                exit 1
                ;;
        esac
    done
    
    # Check if command is provided
    if [ -z "${COMMAND:-}" ]; then
        log_error "No command specified"
        usage
        exit 1
    fi
    
    # Run prerequisites check
    check_prerequisites
    
    # Execute the specified command
    case $COMMAND in
        single-broker-failure)
            simulate_single_broker_failure
            ;;
        multiple-broker-failure)
            simulate_multiple_broker_failure
            ;;
        node-failure)
            simulate_node_failure
            ;;
        network-partition)
            simulate_network_partition
            ;;
        storage-failure)
            simulate_storage_failure
            ;;
        rolling-chaos)
            rolling_chaos
            ;;
        all-scenarios)
            all_scenarios
            ;;
        *)
            log_error "Unknown command: $COMMAND"
            usage
            exit 1
            ;;
    esac
}

# Run main function with all arguments
main "$@"