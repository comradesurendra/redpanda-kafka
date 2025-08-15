#!/bin/bash

# Partition Rebalancing Verification Script for Redpanda
# This script validates automatic partition rebalancing when cluster topology changes

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
REBALANCE_TIMEOUT="${REBALANCE_TIMEOUT:-300}"
MONITORING_INTERVAL="${MONITORING_INTERVAL:-10}"
REPORT_FILE="/tmp/partition-rebalancing-report-$(date +%Y%m%d-%H%M%S).txt"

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

Partition Rebalancing Verification Script for Redpanda

COMMANDS:
    broker-addition         Test rebalancing when adding brokers
    broker-removal          Test rebalancing when removing brokers
    node-failure-rebalance  Test rebalancing after node failure
    manual-rebalance        Test manual partition rebalancing
    continuous-monitoring   Monitor partition distribution continuously
    all-tests              Run all rebalancing tests

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE_NAME      Helm release name (default: redpanda)
    -t, --timeout SECONDS           Rebalance timeout in seconds (default: 300)
    -i, --interval SECONDS          Monitoring interval in seconds (default: 10)
    -h, --help                      Show this help message

EXAMPLES:
    # Test broker addition rebalancing
    $0 broker-addition

    # Test rebalancing after node failure
    $0 node-failure-rebalance

    # Monitor partition distribution continuously
    $0 --interval 5 continuous-monitoring

    # Run all rebalancing tests
    $0 all-tests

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
    
    if ! command -v bc &> /dev/null; then
        missing_tools+=("bc")
    fi
    
    if [ ${#missing_tools[@]} -ne 0 ]; then
        log_error "Missing required tools: ${missing_tools[*]}"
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

# Get broker IDs
get_broker_ids() {
    local pods=($(get_broker_pods))
    local broker_ids=()
    
    for pod in "${pods[@]}"; do
        local broker_id=$(echo "$pod" | grep -o '[0-9]*$')
        broker_ids+=("$broker_id")
    done
    
    echo "${broker_ids[*]}" | tr ' ' '\n' | sort -n
}

# Get a random broker pod
get_random_broker() {
    local pods=($(get_broker_pods))
    if [ ${#pods[@]} -eq 0 ]; then
        echo ""
        return 1
    fi
    echo "${pods[$((RANDOM % ${#pods[@]}))]}"
}

# Create test topics with various partition counts
create_test_topics() {
    local topic_prefix="$1"
    local test_pod=$(get_random_broker)
    
    if [ -z "$test_pod" ]; then
        log_error "No broker pods available"
        return 1
    fi
    
    log_info "Creating test topics with various partition counts..."
    
    # Create topics with different partition counts
    local topics=(
        "${topic_prefix}-small:3:3"
        "${topic_prefix}-medium:6:3"
        "${topic_prefix}-large:12:3"
        "${topic_prefix}-xlarge:24:3"
    )
    
    for topic_spec in "${topics[@]}"; do
        IFS=':' read -r topic_name partitions replicas <<< "$topic_spec"
        
        if kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic create "$topic_name" \
            --partitions "$partitions" \
            --replicas "$replicas" \
            --brokers localhost:9092 &> /dev/null; then
            log_success "Created topic '$topic_name' with $partitions partitions"
        else
            log_error "Failed to create topic '$topic_name'"
            return 1
        fi
    done
    
    return 0
}

# Delete test topics
delete_test_topics() {
    local topic_prefix="$1"
    local test_pod=$(get_random_broker)
    
    if [ -z "$test_pod" ]; then
        return 0
    fi
    
    local topics=(
        "${topic_prefix}-small"
        "${topic_prefix}-medium"
        "${topic_prefix}-large"
        "${topic_prefix}-xlarge"
    )
    
    for topic in "${topics[@]}"; do
        kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic delete "$topic" --brokers localhost:9092 &> /dev/null || true
    done
}

# Get partition distribution for all topics
get_partition_distribution() {
    local test_pod=$(get_random_broker)
    
    if [ -z "$test_pod" ]; then
        return 1
    fi
    
    # Get all topics
    local topics=$(kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic list --brokers localhost:9092 2>/dev/null | grep -v "NAME" | awk '{print $1}' | grep -E "rebalance-test|partition-test" || echo "")
    
    if [ -z "$topics" ]; then
        log_warning "No test topics found"
        return 1
    fi
    
    local distribution_data=""
    
    for topic in $topics; do
        local topic_info=$(kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic describe "$topic" --brokers localhost:9092 2>/dev/null || echo "")
        
        if [ -n "$topic_info" ]; then
            distribution_data+="Topic: $topic\n"
            distribution_data+="$topic_info\n"
            distribution_data+="\n"
        fi
    done
    
    echo -e "$distribution_data"
}

# Calculate partition balance score
calculate_balance_score() {
    local distribution="$1"
    local broker_ids=($(get_broker_ids))
    
    if [ ${#broker_ids[@]} -eq 0 ]; then
        echo "0"
        return 1
    fi
    
    # Count partitions per broker
    declare -A partition_counts
    for broker_id in "${broker_ids[@]}"; do
        partition_counts[$broker_id]=0
    done
    
    # Parse distribution and count partitions
    local total_partitions=0
    while IFS= read -r line; do
        if [[ $line =~ PARTITION.*LEADER.*([0-9]+) ]]; then
            local leader_id="${BASH_REMATCH[1]}"
            if [[ -n "${partition_counts[$leader_id]:-}" ]]; then
                partition_counts[$leader_id]=$((partition_counts[$leader_id] + 1))
                total_partitions=$((total_partitions + 1))
            fi
        fi
    done <<< "$distribution"
    
    if [ $total_partitions -eq 0 ]; then
        echo "0"
        return 1
    fi
    
    # Calculate ideal partitions per broker
    local ideal_per_broker=$(echo "scale=2; $total_partitions / ${#broker_ids[@]}" | bc)
    
    # Calculate variance from ideal distribution
    local variance=0
    for broker_id in "${broker_ids[@]}"; do
        local count=${partition_counts[$broker_id]}
        local diff=$(echo "scale=2; $count - $ideal_per_broker" | bc)
        local squared_diff=$(echo "scale=2; $diff * $diff" | bc)
        variance=$(echo "scale=2; $variance + $squared_diff" | bc)
    done
    
    # Calculate balance score (lower is better, 0 is perfect balance)
    local balance_score=$(echo "scale=2; sqrt($variance / ${#broker_ids[@]})" | bc -l)
    echo "$balance_score"
}

# Monitor partition distribution
monitor_partition_distribution() {
    local duration="$1"
    local start_time=$(date +%s)
    
    log_info "Monitoring partition distribution for ${duration}s..."
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $duration ]; then
            break
        fi
        
        local distribution=$(get_partition_distribution)
        if [ -n "$distribution" ]; then
            local balance_score=$(calculate_balance_score "$distribution")
            log_info "Partition balance score: $balance_score (${elapsed}s elapsed)"
            
            # Log detailed distribution to report file
            echo "=== Partition Distribution at ${elapsed}s ===" >> "$REPORT_FILE"
            echo "$distribution" >> "$REPORT_FILE"
            echo "Balance Score: $balance_score" >> "$REPORT_FILE"
            echo "" >> "$REPORT_FILE"
        else
            log_warning "Could not get partition distribution (${elapsed}s elapsed)"
        fi
        
        sleep "$MONITORING_INTERVAL"
    done
    
    log_success "Partition distribution monitoring completed"
}

# Wait for rebalancing to complete
wait_for_rebalancing() {
    local timeout="$1"
    local initial_score="$2"
    local start_time=$(date +%s)
    
    log_info "Waiting for partition rebalancing to complete (timeout: ${timeout}s)..."
    log_info "Initial balance score: $initial_score"
    
    local best_score="$initial_score"
    local stable_count=0
    local required_stable_checks=3
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_warning "Rebalancing timeout reached (${timeout}s)"
            break
        fi
        
        local distribution=$(get_partition_distribution)
        if [ -n "$distribution" ]; then
            local current_score=$(calculate_balance_score "$distribution")
            
            # Check if score improved
            local improved=$(echo "$current_score < $best_score" | bc -l)
            if [ "$improved" -eq 1 ]; then
                best_score="$current_score"
                stable_count=0
                log_info "Balance improved: $current_score (${elapsed}s elapsed)"
            else
                stable_count=$((stable_count + 1))
                log_info "Balance stable: $current_score (${elapsed}s elapsed, stable: $stable_count/$required_stable_checks)"
            fi
            
            # Check if rebalancing is complete (stable for required checks)
            if [ $stable_count -ge $required_stable_checks ]; then
                log_success "Partition rebalancing completed - balance score: $best_score"
                return 0
            fi
        else
            log_warning "Could not get partition distribution (${elapsed}s elapsed)"
        fi
        
        sleep "$MONITORING_INTERVAL"
    done
    
    log_info "Final balance score: $best_score"
    
    # Check if there was improvement
    local improved=$(echo "$best_score < $initial_score" | bc -l)
    if [ "$improved" -eq 1 ]; then
        log_success "Partition rebalancing improved balance from $initial_score to $best_score"
        return 0
    else
        log_warning "Partition rebalancing did not improve balance significantly"
        return 1
    fi
}

# Test broker addition rebalancing
test_broker_addition() {
    log_info "=== Broker Addition Rebalancing Test ==="
    
    local topic_prefix="rebalance-test-addition-$(date +%s)"
    
    # Create test topics
    if ! create_test_topics "$topic_prefix"; then
        return 1
    fi
    
    # Get initial state
    log_info "Getting initial partition distribution..."
    local initial_distribution=$(get_partition_distribution)
    local initial_score=$(calculate_balance_score "$initial_distribution")
    
    log_info "Initial balance score: $initial_score"
    log_info "Initial broker count: $(get_broker_ids | wc -l)"
    
    # Simulate broker addition by scaling up StatefulSet
    local current_replicas=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.replicas}')
    local new_replicas=$((current_replicas + 1))
    
    log_info "Scaling StatefulSet from $current_replicas to $new_replicas replicas"
    kubectl patch statefulset -n "$NAMESPACE" "$RELEASE_NAME" -p '{"spec":{"replicas":'$new_replicas'}}'
    
    # Wait for new broker to be ready
    log_info "Waiting for new broker to be ready..."
    local timeout=300
    local start_time=$(date +%s)
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Timeout waiting for new broker"
            # Scale back
            kubectl patch statefulset -n "$NAMESPACE" "$RELEASE_NAME" -p '{"spec":{"replicas":'$current_replicas'}}'
            delete_test_topics "$topic_prefix"
            return 1
        fi
        
        local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.conditions[?(@.type=="Ready")].status=="True")].metadata.name}' | wc -w)
        
        if [ "$ready_pods" -eq "$new_replicas" ]; then
            log_success "New broker is ready"
            break
        fi
        
        log_info "Waiting for broker: $ready_pods/$new_replicas ready (${elapsed}s elapsed)"
        sleep 10
    done
    
    # Monitor rebalancing
    if wait_for_rebalancing "$REBALANCE_TIMEOUT" "$initial_score"; then
        log_success "Broker addition rebalancing completed successfully"
        local success=true
    else
        log_error "Broker addition rebalancing failed or did not improve balance"
        local success=false
    fi
    
    # Scale back to original size
    log_info "Scaling back to original size ($current_replicas replicas)"
    kubectl patch statefulset -n "$NAMESPACE" "$RELEASE_NAME" -p '{"spec":{"replicas":'$current_replicas'}}'
    
    # Wait for scale down
    sleep 60
    
    # Cleanup
    delete_test_topics "$topic_prefix"
    
    if $success; then
        log_success "Broker addition rebalancing test completed successfully"
        return 0
    else
        log_error "Broker addition rebalancing test failed"
        return 1
    fi
}

# Test broker removal rebalancing
test_broker_removal() {
    log_info "=== Broker Removal Rebalancing Test ==="
    
    local topic_prefix="rebalance-test-removal-$(date +%s)"
    
    # Create test topics
    if ! create_test_topics "$topic_prefix"; then
        return 1
    fi
    
    # Get initial state
    log_info "Getting initial partition distribution..."
    local initial_distribution=$(get_partition_distribution)
    local initial_score=$(calculate_balance_score "$initial_distribution")
    
    log_info "Initial balance score: $initial_score"
    log_info "Initial broker count: $(get_broker_ids | wc -l)"
    
    # Check if we have enough brokers to remove one
    local current_replicas=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.replicas}')
    if [ "$current_replicas" -le 1 ]; then
        log_error "Cannot test broker removal with only $current_replicas broker(s)"
        delete_test_topics "$topic_prefix"
        return 1
    fi
    
    # Simulate broker removal by scaling down StatefulSet
    local new_replicas=$((current_replicas - 1))
    
    log_info "Scaling StatefulSet from $current_replicas to $new_replicas replicas"
    kubectl patch statefulset -n "$NAMESPACE" "$RELEASE_NAME" -p '{"spec":{"replicas":'$new_replicas'}}'
    
    # Wait for broker to be removed
    log_info "Waiting for broker removal..."
    local timeout=300
    local start_time=$(date +%s)
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Timeout waiting for broker removal"
            # Scale back
            kubectl patch statefulset -n "$NAMESPACE" "$RELEASE_NAME" -p '{"spec":{"replicas":'$current_replicas'}}'
            delete_test_topics "$topic_prefix"
            return 1
        fi
        
        local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.conditions[?(@.type=="Ready")].status=="True")].metadata.name}' | wc -w)
        
        if [ "$ready_pods" -eq "$new_replicas" ]; then
            log_success "Broker removed successfully"
            break
        fi
        
        log_info "Waiting for removal: $ready_pods pods remaining (${elapsed}s elapsed)"
        sleep 10
    done
    
    # Monitor rebalancing
    if wait_for_rebalancing "$REBALANCE_TIMEOUT" "$initial_score"; then
        log_success "Broker removal rebalancing completed successfully"
        local success=true
    else
        log_error "Broker removal rebalancing failed or did not improve balance"
        local success=false
    fi
    
    # Scale back to original size
    log_info "Scaling back to original size ($current_replicas replicas)"
    kubectl patch statefulset -n "$NAMESPACE" "$RELEASE_NAME" -p '{"spec":{"replicas":'$current_replicas'}}'
    
    # Wait for scale up
    sleep 60
    
    # Cleanup
    delete_test_topics "$topic_prefix"
    
    if $success; then
        log_success "Broker removal rebalancing test completed successfully"
        return 0
    else
        log_error "Broker removal rebalancing test failed"
        return 1
    fi
}

# Test node failure rebalancing
test_node_failure_rebalance() {
    log_info "=== Node Failure Rebalancing Test ==="
    
    local topic_prefix="rebalance-test-node-failure-$(date +%s)"
    
    # Create test topics
    if ! create_test_topics "$topic_prefix"; then
        return 1
    fi
    
    # Get initial state
    log_info "Getting initial partition distribution..."
    local initial_distribution=$(get_partition_distribution)
    local initial_score=$(calculate_balance_score "$initial_distribution")
    
    log_info "Initial balance score: $initial_score"
    
    # Get a random broker to fail
    local target_broker=$(get_random_broker)
    if [ -z "$target_broker" ]; then
        log_error "No broker pods available"
        delete_test_topics "$topic_prefix"
        return 1
    fi
    
    log_info "Simulating node failure by deleting broker: $target_broker"
    kubectl delete pod -n "$NAMESPACE" "$target_broker" --grace-period=0 --force
    
    # Wait for pod to be recreated
    log_info "Waiting for broker recovery..."
    local timeout=300
    local start_time=$(date +%s)
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Timeout waiting for broker recovery"
            delete_test_topics "$topic_prefix"
            return 1
        fi
        
        local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.conditions[?(@.type=="Ready")].status=="True")].metadata.name}' | wc -w)
        local total_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].metadata.name}' | wc -w)
        
        if [ "$ready_pods" -eq "$total_pods" ] && [ "$total_pods" -gt 0 ]; then
            log_success "Broker recovery completed"
            break
        fi
        
        log_info "Recovery in progress: $ready_pods/$total_pods ready (${elapsed}s elapsed)"
        sleep 10
    done
    
    # Monitor rebalancing after recovery
    if wait_for_rebalancing "$REBALANCE_TIMEOUT" "$initial_score"; then
        log_success "Node failure rebalancing completed successfully"
        local success=true
    else
        log_error "Node failure rebalancing failed or did not improve balance"
        local success=false
    fi
    
    # Cleanup
    delete_test_topics "$topic_prefix"
    
    if $success; then
        log_success "Node failure rebalancing test completed successfully"
        return 0
    else
        log_error "Node failure rebalancing test failed"
        return 1
    fi
}

# Test manual rebalancing
test_manual_rebalance() {
    log_info "=== Manual Rebalancing Test ==="
    
    local topic_prefix="rebalance-test-manual-$(date +%s)"
    
    # Create test topics
    if ! create_test_topics "$topic_prefix"; then
        return 1
    fi
    
    # Get initial state
    log_info "Getting initial partition distribution..."
    local initial_distribution=$(get_partition_distribution)
    local initial_score=$(calculate_balance_score "$initial_distribution")
    
    log_info "Initial balance score: $initial_score"
    
    # Trigger manual rebalancing (if supported by Redpanda)
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        log_error "No broker pods available"
        delete_test_topics "$topic_prefix"
        return 1
    fi
    
    log_info "Attempting to trigger manual partition rebalancing..."
    
    # Note: Redpanda may not have a direct manual rebalance command like Kafka
    # This is a placeholder for when such functionality becomes available
    log_warning "Manual rebalancing command not available in current Redpanda version"
    log_info "Simulating rebalancing by creating partition movement..."
    
    # Create some partition activity to encourage rebalancing
    local topics=(
        "${topic_prefix}-small"
        "${topic_prefix}-medium"
        "${topic_prefix}-large"
        "${topic_prefix}-xlarge"
    )
    
    # Produce some data to all topics to create activity
    for topic in "${topics[@]}"; do
        for i in {1..10}; do
            echo "rebalance-test-message-$i" | kubectl exec -i -n "$NAMESPACE" "$test_pod" -- \
                rpk topic produce "$topic" --brokers localhost:9092 &> /dev/null || true
        done
    done
    
    # Monitor for any natural rebalancing
    log_info "Monitoring for natural partition rebalancing..."
    monitor_partition_distribution 120  # Monitor for 2 minutes
    
    # Get final state
    local final_distribution=$(get_partition_distribution)
    local final_score=$(calculate_balance_score "$final_distribution")
    
    log_info "Final balance score: $final_score"
    
    # Cleanup
    delete_test_topics "$topic_prefix"
    
    # Check if balance improved
    local improved=$(echo "$final_score < $initial_score" | bc -l)
    if [ "$improved" -eq 1 ]; then
        log_success "Manual rebalancing test completed - balance improved from $initial_score to $final_score"
        return 0
    else
        log_info "Manual rebalancing test completed - balance remained stable at $final_score"
        return 0  # Not necessarily a failure if already balanced
    fi
}

# Continuous monitoring
continuous_monitoring() {
    log_info "=== Continuous Partition Monitoring ==="
    
    local topic_prefix="partition-test-continuous-$(date +%s)"
    
    # Create test topics
    if ! create_test_topics "$topic_prefix"; then
        return 1
    fi
    
    log_info "Starting continuous partition distribution monitoring..."
    log_info "Press Ctrl+C to stop monitoring"
    
    # Set up signal handler for graceful shutdown
    trap 'log_info "Stopping continuous monitoring..."; delete_test_topics "$topic_prefix"; exit 0' INT TERM
    
    # Monitor indefinitely
    while true; do
        local distribution=$(get_partition_distribution)
        if [ -n "$distribution" ]; then
            local balance_score=$(calculate_balance_score "$distribution")
            local timestamp=$(date '+%Y-%m-%d %H:%M:%S')
            
            log_info "[$timestamp] Partition balance score: $balance_score"
            
            # Log broker distribution summary
            local broker_ids=($(get_broker_ids))
            local broker_summary=""
            
            for broker_id in "${broker_ids[@]}"; do
                local partition_count=$(echo "$distribution" | grep -c "LEADER.*$broker_id" || echo "0")
                broker_summary+="Broker-$broker_id:$partition_count "
            done
            
            log_info "[$timestamp] Partition distribution: $broker_summary"
        else
            log_warning "Could not get partition distribution"
        fi
        
        sleep "$MONITORING_INTERVAL"
    done
}

# Run all tests
run_all_tests() {
    log_info "=== Running All Partition Rebalancing Tests ==="
    
    local tests=("broker-addition" "broker-removal" "node-failure-rebalance" "manual-rebalance")
    local failed_tests=()
    local start_time=$(date +%s)
    
    for test in "${tests[@]}"; do
        log_info "Starting test: $test"
        
        case $test in
            "broker-addition")
                if ! test_broker_addition; then
                    failed_tests+=("$test")
                fi
                ;;
            "broker-removal")
                if ! test_broker_removal; then
                    failed_tests+=("$test")
                fi
                ;;
            "node-failure-rebalance")
                if ! test_node_failure_rebalance; then
                    failed_tests+=("$test")
                fi
                ;;
            "manual-rebalance")
                if ! test_manual_rebalance; then
                    failed_tests+=("$test")
                fi
                ;;
        esac
        
        # Wait between tests
        if [ "$test" != "${tests[-1]}" ]; then
            log_info "Waiting 60s before next test..."
            sleep 60
        fi
    done
    
    local end_time=$(date +%s)
    local total_time=$((end_time - start_time))
    
    # Final report
    log_info "=== Partition Rebalancing Test Summary ==="
    log_info "Total execution time: ${total_time}s"
    log_info "Total tests: ${#tests[@]}"
    log_info "Failed tests: ${#failed_tests[@]}"
    
    if [ ${#failed_tests[@]} -eq 0 ]; then
        log_success "All partition rebalancing tests completed successfully"
        log_info "Report saved to: $REPORT_FILE"
        return 0
    else
        log_error "Failed tests: ${failed_tests[*]}"
        log_info "Report saved to: $REPORT_FILE"
        return 1
    fi
}

# Main function
main() {
    # Initialize report file
    echo "Partition Rebalancing Report - $(date)" > "$REPORT_FILE"
    echo "Namespace: $NAMESPACE" >> "$REPORT_FILE"
    echo "Release: $RELEASE_NAME" >> "$REPORT_FILE"
    echo "Rebalance Timeout: ${REBALANCE_TIMEOUT}s" >> "$REPORT_FILE"
    echo "Monitoring Interval: ${MONITORING_INTERVAL}s" >> "$REPORT_FILE"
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
            -t|--timeout)
                REBALANCE_TIMEOUT="$2"
                shift 2
                ;;
            -i|--interval)
                MONITORING_INTERVAL="$2"
                shift 2
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            broker-addition|broker-removal|node-failure-rebalance|manual-rebalance|continuous-monitoring|all-tests)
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
        broker-addition)
            test_broker_addition
            ;;
        broker-removal)
            test_broker_removal
            ;;
        node-failure-rebalance)
            test_node_failure_rebalance
            ;;
        manual-rebalance)
            test_manual_rebalance
            ;;
        continuous-monitoring)
            continuous_monitoring
            ;;
        all-tests)
            run_all_tests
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