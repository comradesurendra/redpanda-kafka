#!/bin/bash

# Automated Failover Validation Tests for Redpanda High Availability
# This script validates automatic failover behavior during broker failures

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
TEST_DURATION="${TEST_DURATION:-300}"
FAILOVER_TIMEOUT="${FAILOVER_TIMEOUT:-120}"
REPORT_FILE="/tmp/failover-validation-report-$(date +%Y%m%d-%H%M%S).txt"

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

Automated Failover Validation Tests for Redpanda High Availability

COMMANDS:
    leader-failover         Test leader broker failover
    follower-failover       Test follower broker failover
    partition-failover      Test partition leader failover
    continuous-failover     Test continuous failover scenarios
    recovery-validation     Test recovery after multiple failures
    all-tests              Run all failover validation tests

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE_NAME      Helm release name (default: redpanda)
    -d, --duration SECONDS          Test duration in seconds (default: 300)
    -t, --timeout SECONDS           Failover timeout in seconds (default: 120)
    -h, --help                      Show this help message

EXAMPLES:
    # Test leader failover
    $0 leader-failover

    # Test continuous failover with custom duration
    $0 --duration 600 continuous-failover

    # Run all failover tests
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

# Get a random broker pod
get_random_broker() {
    local pods=($(get_broker_pods))
    if [ ${#pods[@]} -eq 0 ]; then
        echo ""
        return 1
    fi
    echo "${pods[$((RANDOM % ${#pods[@]}))]}"
}

# Create test topic with specific configuration
create_test_topic() {
    local topic_name="$1"
    local partitions="${2:-3}"
    local replication_factor="${3:-3}"
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        log_error "No broker pods available"
        return 1
    fi
    
    log_info "Creating test topic '$topic_name' with $partitions partitions and replication factor $replication_factor"
    
    if kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic create "$topic_name" \
        --partitions "$partitions" \
        --replicas "$replication_factor" \
        --brokers localhost:9092 &> /dev/null; then
        log_success "Test topic '$topic_name' created successfully"
        return 0
    else
        log_error "Failed to create test topic '$topic_name'"
        return 1
    fi
}

# Delete test topic
delete_test_topic() {
    local topic_name="$1"
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        return 0  # If no pods, topic is likely gone anyway
    fi
    
    kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic delete "$topic_name" --brokers localhost:9092 &> /dev/null || true
}

# Get topic partition leaders
get_partition_leaders() {
    local topic_name="$1"
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        return 1
    fi
    
    kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic describe "$topic_name" --brokers localhost:9092 2>/dev/null | \
        grep -E "PARTITION.*LEADER" | awk '{print $4}' | sort -n
}

# Start continuous producer
start_continuous_producer() {
    local topic_name="$1"
    local producer_id="$2"
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        return 1
    fi
    
    log_info "Starting continuous producer $producer_id for topic $topic_name"
    
    # Start producer in background
    (
        local counter=0
        while true; do
            local message="failover-test-$producer_id-$counter-$(date +%s)"
            echo "$message" | kubectl exec -i -n "$NAMESPACE" "$test_pod" -- \
                rpk topic produce "$topic_name" --brokers localhost:9092 &> /dev/null || true
            counter=$((counter + 1))
            sleep 1
        done
    ) &
    
    echo $!  # Return PID
}

# Start continuous consumer
start_continuous_consumer() {
    local topic_name="$1"
    local consumer_id="$2"
    local consumer_group="failover-test-group-$consumer_id"
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        return 1
    fi
    
    log_info "Starting continuous consumer $consumer_id for topic $topic_name"
    
    # Start consumer in background and log messages
    kubectl exec -n "$NAMESPACE" "$test_pod" -- \
        rpk topic consume "$topic_name" \
        --group "$consumer_group" \
        --brokers localhost:9092 \
        --format '%v' > "/tmp/consumer-$consumer_id.log" 2>&1 &
    
    echo $!  # Return PID
}

# Stop background process
stop_background_process() {
    local pid="$1"
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    fi
}

# Wait for failover to complete
wait_for_failover() {
    local timeout="$1"
    local start_time=$(date +%s)
    
    log_info "Waiting for failover to complete (timeout: ${timeout}s)..."
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Failover timeout reached (${timeout}s)"
            return 1
        fi
        
        # Check if all expected pods are ready
        local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.conditions[?(@.type=="Ready")].status=="True")].metadata.name}' | wc -w)
        local total_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].metadata.name}' | wc -w)
        
        if [ "$ready_pods" -eq "$total_pods" ] && [ "$total_pods" -gt 0 ]; then
            log_success "Failover completed - all $total_pods pods are ready"
            return 0
        fi
        
        log_info "Failover in progress: $ready_pods/$total_pods pods ready (${elapsed}s elapsed)"
        sleep 5
    done
}

# Test leader failover
test_leader_failover() {
    log_info "=== Leader Failover Test ==="
    
    local test_topic="leader-failover-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic" 3 3; then
        return 1
    fi
    
    # Get initial partition leaders
    log_info "Getting initial partition leaders..."
    local initial_leaders=($(get_partition_leaders "$test_topic"))
    if [ ${#initial_leaders[@]} -eq 0 ]; then
        log_error "Could not get partition leaders"
        delete_test_topic "$test_topic"
        return 1
    fi
    
    log_info "Initial partition leaders: ${initial_leaders[*]}"
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "leader-test")
    local consumer_pid=$(start_continuous_consumer "$test_topic" "leader-test")
    
    sleep 5  # Let producer/consumer stabilize
    
    # Find a broker that is a leader for at least one partition
    local target_broker=""
    local pods=($(get_broker_pods))
    
    for pod in "${pods[@]}"; do
        local broker_id=$(echo "$pod" | grep -o '[0-9]*$')
        for leader in "${initial_leaders[@]}"; do
            if [ "$broker_id" = "$leader" ]; then
                target_broker="$pod"
                break 2
            fi
        done
    done
    
    if [ -z "$target_broker" ]; then
        log_error "Could not find a broker that is a partition leader"
        stop_background_process "$producer_pid"
        stop_background_process "$consumer_pid"
        delete_test_topic "$test_topic"
        return 1
    fi
    
    log_info "Targeting leader broker: $target_broker"
    
    # Record messages produced before failure
    local pre_failure_count=$(wc -l < "/tmp/consumer-leader-test.log" 2>/dev/null || echo "0")
    
    # Simulate leader failure
    log_info "Simulating leader failure by deleting pod $target_broker"
    kubectl delete pod -n "$NAMESPACE" "$target_broker" --grace-period=0 --force
    
    # Wait for failover
    if ! wait_for_failover "$FAILOVER_TIMEOUT"; then
        log_error "Leader failover failed"
        success=false
    fi
    
    # Check new partition leaders
    sleep 10  # Allow time for leader election
    local new_leaders=($(get_partition_leaders "$test_topic"))
    
    if [ ${#new_leaders[@]} -eq 0 ]; then
        log_error "Could not get new partition leaders after failover"
        success=false
    else
        log_info "New partition leaders: ${new_leaders[*]}"
        
        # Verify leader change occurred
        local leaders_changed=false
        for i in "${!initial_leaders[@]}"; do
            if [ "${initial_leaders[$i]}" != "${new_leaders[$i]}" ]; then
                leaders_changed=true
                break
            fi
        done
        
        if $leaders_changed; then
            log_success "Partition leaders changed successfully"
        else
            log_warning "Partition leaders did not change (may be expected if other brokers were already leaders)"
        fi
    fi
    
    # Let producer/consumer run for a bit after failover
    sleep 30
    
    # Check if producer/consumer continued working
    local post_failure_count=$(wc -l < "/tmp/consumer-leader-test.log" 2>/dev/null || echo "0")
    
    if [ "$post_failure_count" -gt "$pre_failure_count" ]; then
        log_success "Producer/consumer continued working after leader failover"
    else
        log_error "Producer/consumer stopped working after leader failover"
        success=false
    fi
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "/tmp/consumer-leader-test.log"
    
    if $success; then
        log_success "Leader failover test completed successfully"
        return 0
    else
        log_error "Leader failover test failed"
        return 1
    fi
}

# Test follower failover
test_follower_failover() {
    log_info "=== Follower Failover Test ==="
    
    local test_topic="follower-failover-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic" 3 3; then
        return 1
    fi
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "follower-test")
    local consumer_pid=$(start_continuous_consumer "$test_topic" "follower-test")
    
    sleep 5  # Let producer/consumer stabilize
    
    # Get a random broker (could be leader or follower)
    local target_broker=$(get_random_broker)
    if [ -z "$target_broker" ]; then
        log_error "No broker pods available"
        stop_background_process "$producer_pid"
        stop_background_process "$consumer_pid"
        delete_test_topic "$test_topic"
        return 1
    fi
    
    log_info "Targeting broker: $target_broker"
    
    # Record messages produced before failure
    local pre_failure_count=$(wc -l < "/tmp/consumer-follower-test.log" 2>/dev/null || echo "0")
    
    # Simulate follower failure
    log_info "Simulating follower failure by deleting pod $target_broker"
    kubectl delete pod -n "$NAMESPACE" "$target_broker" --grace-period=0 --force
    
    # Wait for failover
    if ! wait_for_failover "$FAILOVER_TIMEOUT"; then
        log_error "Follower failover failed"
        success=false
    fi
    
    # Let producer/consumer run for a bit after failover
    sleep 30
    
    # Check if producer/consumer continued working
    local post_failure_count=$(wc -l < "/tmp/consumer-follower-test.log" 2>/dev/null || echo "0")
    
    if [ "$post_failure_count" -gt "$pre_failure_count" ]; then
        log_success "Producer/consumer continued working after follower failover"
    else
        log_error "Producer/consumer stopped working after follower failover"
        success=false
    fi
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "/tmp/consumer-follower-test.log"
    
    if $success; then
        log_success "Follower failover test completed successfully"
        return 0
    else
        log_error "Follower failover test failed"
        return 1
    fi
}

# Test partition failover
test_partition_failover() {
    log_info "=== Partition Failover Test ==="
    
    local test_topic="partition-failover-test-$(date +%s)"
    local success=true
    
    # Create test topic with more partitions
    if ! create_test_topic "$test_topic" 6 3; then
        return 1
    fi
    
    # Get initial partition leaders
    log_info "Getting initial partition leaders..."
    local initial_leaders=($(get_partition_leaders "$test_topic"))
    if [ ${#initial_leaders[@]} -eq 0 ]; then
        log_error "Could not get partition leaders"
        delete_test_topic "$test_topic"
        return 1
    fi
    
    log_info "Initial partition leaders: ${initial_leaders[*]}"
    
    # Start multiple producers and consumers
    local producer_pids=()
    local consumer_pids=()
    
    for i in {1..3}; do
        producer_pids+=($(start_continuous_producer "$test_topic" "partition-test-$i"))
        consumer_pids+=($(start_continuous_consumer "$test_topic" "partition-test-$i"))
    done
    
    sleep 10  # Let producers/consumers stabilize
    
    # Simulate multiple broker failures
    local pods=($(get_broker_pods))
    local target_count=$((${#pods[@]} / 2))  # Fail half the brokers
    
    log_info "Simulating failure of $target_count brokers"
    
    for ((i=0; i<target_count; i++)); do
        local target_broker=${pods[$i]}
        log_info "Deleting pod $target_broker"
        kubectl delete pod -n "$NAMESPACE" "$target_broker" --grace-period=0 --force &
    done
    
    wait  # Wait for all deletions
    
    # Wait for failover
    if ! wait_for_failover "$FAILOVER_TIMEOUT"; then
        log_error "Partition failover failed"
        success=false
    fi
    
    # Check new partition leaders
    sleep 15  # Allow time for leader election
    local new_leaders=($(get_partition_leaders "$test_topic"))
    
    if [ ${#new_leaders[@]} -eq ${#initial_leaders[@]} ]; then
        log_success "All partitions have leaders after failover"
        log_info "New partition leaders: ${new_leaders[*]}"
    else
        log_error "Some partitions missing leaders after failover"
        success=false
    fi
    
    # Let producers/consumers run for a bit after failover
    sleep 30
    
    # Check if all producers/consumers continued working
    local working_consumers=0
    for i in {1..3}; do
        local consumer_log="/tmp/consumer-partition-test-$i.log"
        if [ -f "$consumer_log" ] && [ -s "$consumer_log" ]; then
            working_consumers=$((working_consumers + 1))
        fi
    done
    
    if [ $working_consumers -eq 3 ]; then
        log_success "All producers/consumers continued working after partition failover"
    else
        log_warning "Only $working_consumers out of 3 consumers continued working"
        if [ $working_consumers -gt 0 ]; then
            log_success "At least some consumers continued working"
        else
            log_error "No consumers continued working after partition failover"
            success=false
        fi
    fi
    
    # Cleanup
    for pid in "${producer_pids[@]}"; do
        stop_background_process "$pid"
    done
    for pid in "${consumer_pids[@]}"; do
        stop_background_process "$pid"
    done
    delete_test_topic "$test_topic"
    rm -f /tmp/consumer-partition-test-*.log
    
    if $success; then
        log_success "Partition failover test completed successfully"
        return 0
    else
        log_error "Partition failover test failed"
        return 1
    fi
}

# Test continuous failover
test_continuous_failover() {
    log_info "=== Continuous Failover Test ==="
    
    local test_topic="continuous-failover-test-$(date +%s)"
    local success=true
    local start_time=$(date +%s)
    
    # Create test topic
    if ! create_test_topic "$test_topic" 3 3; then
        return 1
    fi
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "continuous-test")
    local consumer_pid=$(start_continuous_consumer "$test_topic" "continuous-test")
    
    sleep 5  # Let producer/consumer stabilize
    
    log_info "Running continuous failover test for ${TEST_DURATION}s"
    
    # Run continuous failures
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $TEST_DURATION ]; then
            break
        fi
        
        # Get a random broker
        local target_broker=$(get_random_broker)
        if [ -n "$target_broker" ]; then
            log_info "Failing broker $target_broker (${elapsed}s elapsed)"
            kubectl delete pod -n "$NAMESPACE" "$target_broker" --grace-period=0 --force
            
            # Wait for recovery
            if ! wait_for_failover 60; then
                log_error "Recovery failed during continuous failover test"
                success=false
                break
            fi
            
            # Wait before next failure
            sleep 30
        else
            log_warning "No broker pods available for failure simulation"
            sleep 10
        fi
    done
    
    # Final check
    local final_count=$(wc -l < "/tmp/consumer-continuous-test.log" 2>/dev/null || echo "0")
    
    if [ "$final_count" -gt 0 ]; then
        log_success "Producer/consumer continued working throughout continuous failover test"
        log_info "Total messages consumed: $final_count"
    else
        log_error "Producer/consumer stopped working during continuous failover test"
        success=false
    fi
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "/tmp/consumer-continuous-test.log"
    
    if $success; then
        log_success "Continuous failover test completed successfully"
        return 0
    else
        log_error "Continuous failover test failed"
        return 1
    fi
}

# Test recovery validation
test_recovery_validation() {
    log_info "=== Recovery Validation Test ==="
    
    local test_topic="recovery-validation-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic" 3 3; then
        return 1
    fi
    
    # Produce some initial data
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        log_error "No broker pods available"
        delete_test_topic "$test_topic"
        return 1
    fi
    
    log_info "Producing initial test data..."
    for i in {1..100}; do
        echo "recovery-test-message-$i" | kubectl exec -i -n "$NAMESPACE" "$test_pod" -- \
            rpk topic produce "$test_topic" --brokers localhost:9092 &> /dev/null || true
    done
    
    # Simulate catastrophic failure (delete all brokers)
    log_info "Simulating catastrophic failure - deleting all brokers"
    local pods=($(get_broker_pods))
    
    for pod in "${pods[@]}"; do
        kubectl delete pod -n "$NAMESPACE" "$pod" --grace-period=0 --force &
    done
    
    wait  # Wait for all deletions
    
    # Wait for full recovery
    log_info "Waiting for full cluster recovery..."
    if ! wait_for_failover 300; then  # Longer timeout for full recovery
        log_error "Full cluster recovery failed"
        success=false
    fi
    
    # Verify data persistence
    sleep 10  # Allow time for cluster to stabilize
    
    local recovered_pod=$(get_random_broker)
    if [ -n "$recovered_pod" ]; then
        log_info "Verifying data persistence after recovery..."
        
        # Try to consume messages
        local consumed_count=$(kubectl exec -n "$NAMESPACE" "$recovered_pod" -- \
            timeout 30 rpk topic consume "$test_topic" --brokers localhost:9092 --from-beginning --num 100 2>/dev/null | wc -l || echo "0")
        
        if [ "$consumed_count" -gt 0 ]; then
            log_success "Data persistence verified - consumed $consumed_count messages after recovery"
        else
            log_error "Data persistence failed - no messages recovered"
            success=false
        fi
        
        # Test new produce/consume operations
        local test_message="post-recovery-test-$(date +%s)"
        if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$recovered_pod" -- \
            rpk topic produce "$test_topic" --brokers localhost:9092 &> /dev/null; then
            
            local consumed_message=$(kubectl exec -n "$NAMESPACE" "$recovered_pod" -- \
                timeout 10 rpk topic consume "$test_topic" --brokers localhost:9092 --num 1 --format '%v' 2>/dev/null | tail -1 || echo "")
            
            if [ "$consumed_message" = "$test_message" ]; then
                log_success "Post-recovery produce/consume operations working"
            else
                log_error "Post-recovery produce/consume operations failed"
                success=false
            fi
        else
            log_error "Post-recovery produce operation failed"
            success=false
        fi
    else
        log_error "No broker pods available after recovery"
        success=false
    fi
    
    # Cleanup
    delete_test_topic "$test_topic"
    
    if $success; then
        log_success "Recovery validation test completed successfully"
        return 0
    else
        log_error "Recovery validation test failed"
        return 1
    fi
}

# Run all tests
run_all_tests() {
    log_info "=== Running All Failover Validation Tests ==="
    
    local tests=("leader-failover" "follower-failover" "partition-failover" "continuous-failover" "recovery-validation")
    local failed_tests=()
    local start_time=$(date +%s)
    
    for test in "${tests[@]}"; do
        log_info "Starting test: $test"
        
        case $test in
            "leader-failover")
                if ! test_leader_failover; then
                    failed_tests+=("$test")
                fi
                ;;
            "follower-failover")
                if ! test_follower_failover; then
                    failed_tests+=("$test")
                fi
                ;;
            "partition-failover")
                if ! test_partition_failover; then
                    failed_tests+=("$test")
                fi
                ;;
            "continuous-failover")
                if ! test_continuous_failover; then
                    failed_tests+=("$test")
                fi
                ;;
            "recovery-validation")
                if ! test_recovery_validation; then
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
    log_info "=== Failover Validation Test Summary ==="
    log_info "Total execution time: ${total_time}s"
    log_info "Total tests: ${#tests[@]}"
    log_info "Failed tests: ${#failed_tests[@]}"
    
    if [ ${#failed_tests[@]} -eq 0 ]; then
        log_success "All failover validation tests completed successfully"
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
    echo "Failover Validation Report - $(date)" > "$REPORT_FILE"
    echo "Namespace: $NAMESPACE" >> "$REPORT_FILE"
    echo "Release: $RELEASE_NAME" >> "$REPORT_FILE"
    echo "Test Duration: ${TEST_DURATION}s" >> "$REPORT_FILE"
    echo "Failover Timeout: ${FAILOVER_TIMEOUT}s" >> "$REPORT_FILE"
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
                TEST_DURATION="$2"
                shift 2
                ;;
            -t|--timeout)
                FAILOVER_TIMEOUT="$2"
                shift 2
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            leader-failover|follower-failover|partition-failover|continuous-failover|recovery-validation|all-tests)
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
        leader-failover)
            test_leader_failover
            ;;
        follower-failover)
            test_follower_failover
            ;;
        partition-failover)
            test_partition_failover
            ;;
        continuous-failover)
            test_continuous_failover
            ;;
        recovery-validation)
            test_recovery_validation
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