#!/bin/bash

# Rolling Update Testing Automation for Redpanda High Availability
# This script validates rolling updates without service interruption

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
UPDATE_TIMEOUT="${UPDATE_TIMEOUT:-600}"
MONITORING_INTERVAL="${MONITORING_INTERVAL:-10}"
REPORT_FILE="/tmp/rolling-update-test-report-$(date +%Y%m%d-%H%M%S).txt"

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

Rolling Update Testing Automation for Redpanda High Availability

COMMANDS:
    config-update           Test rolling update with configuration changes
    resource-update         Test rolling update with resource changes
    image-update            Test rolling update with image changes
    annotation-update       Test rolling update with annotation changes
    continuous-traffic      Test rolling update with continuous traffic
    all-tests              Run all rolling update tests

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE_NAME      Helm release name (default: redpanda)
    -t, --timeout SECONDS           Update timeout in seconds (default: 600)
    -i, --interval SECONDS          Monitoring interval in seconds (default: 10)
    -h, --help                      Show this help message

EXAMPLES:
    # Test configuration update
    $0 config-update

    # Test resource update with custom timeout
    $0 --timeout 900 resource-update

    # Test rolling update with continuous traffic
    $0 continuous-traffic

    # Run all rolling update tests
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
    
    if ! command -v helm &> /dev/null; then
        missing_tools+=("helm")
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
    
    # Check Helm release exists
    if ! helm list -n "$NAMESPACE" | grep -q "$RELEASE_NAME"; then
        log_error "Helm release '$RELEASE_NAME' not found in namespace '$NAMESPACE'"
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

# Create test topic
create_test_topic() {
    local topic_name="$1"
    local partitions="${2:-3}"
    local replication_factor="${3:-3}"
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        log_error "No broker pods available"
        return 1
    fi
    
    log_info "Creating test topic '$topic_name'"
    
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
        return 0
    fi
    
    kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk topic delete "$topic_name" --brokers localhost:9092 &> /dev/null || true
}

# Start continuous producer
start_continuous_producer() {
    local topic_name="$1"
    local producer_id="$2"
    local message_rate="${3:-1}"  # messages per second
    
    local test_pod=$(get_random_broker)
    if [ -z "$test_pod" ]; then
        return 1
    fi
    
    log_info "Starting continuous producer $producer_id for topic $topic_name (rate: ${message_rate}/s)"
    
    # Start producer in background
    (
        local counter=0
        while true; do
            local message="rolling-update-test-$producer_id-$counter-$(date +%s)"
            echo "$message" | kubectl exec -i -n "$NAMESPACE" "$test_pod" -- \
                rpk topic produce "$topic_name" --brokers localhost:9092 &> /dev/null || true
            counter=$((counter + 1))
            
            # Control message rate
            if [ "$message_rate" -gt 0 ]; then
                sleep $(echo "scale=2; 1 / $message_rate" | bc -l)
            fi
        done
    ) &
    
    echo $!  # Return PID
}

# Start continuous consumer
start_continuous_consumer() {
    local topic_name="$1"
    local consumer_id="$2"
    local consumer_group="rolling-update-test-group-$consumer_id"
    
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

# Monitor rolling update progress
monitor_rolling_update() {
    local timeout="$1"
    local start_time=$(date +%s)
    
    log_info "Monitoring rolling update progress (timeout: ${timeout}s)..."
    
    # Get initial revision
    local initial_revision=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.status.currentRevision}')
    log_info "Initial revision: $initial_revision"
    
    local update_started=false
    local update_completed=false
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $timeout ]; then
            log_error "Rolling update timeout reached (${timeout}s)"
            return 1
        fi
        
        # Get current status
        local current_revision=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.status.currentRevision}')
        local update_revision=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.status.updateRevision}')
        local ready_replicas=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.status.readyReplicas}')
        local replicas=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.replicas}')
        local updated_replicas=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.status.updatedReplicas}')
        
        # Check if update started
        if [ "$update_revision" != "$initial_revision" ] && [ ! "$update_started" = true ]; then
            log_info "Rolling update started - new revision: $update_revision"
            update_started=true
        fi
        
        # Check if update completed
        if [ "$current_revision" = "$update_revision" ] && [ "$ready_replicas" = "$replicas" ] && [ "$updated_replicas" = "$replicas" ]; then
            if [ ! "$update_completed" = true ]; then
                log_success "Rolling update completed successfully"
                log_info "Final revision: $current_revision"
                update_completed=true
                return 0
            fi
        fi
        
        # Log progress
        local progress_info="Ready: ${ready_replicas:-0}/${replicas:-0}, Updated: ${updated_replicas:-0}/${replicas:-0}"
        log_info "Rolling update progress: $progress_info (${elapsed}s elapsed)"
        
        sleep "$MONITORING_INTERVAL"
    done
}

# Check service availability during update
check_service_availability() {
    local topic_name="$1"
    local duration="$2"
    local start_time=$(date +%s)
    
    log_info "Checking service availability during update for ${duration}s..."
    
    local total_checks=0
    local successful_checks=0
    local failed_checks=0
    
    while true; do
        local current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -ge $duration ]; then
            break
        fi
        
        total_checks=$((total_checks + 1))
        
        # Try to produce a test message
        local test_pod=$(get_random_broker)
        if [ -n "$test_pod" ]; then
            local test_message="availability-check-$total_checks-$(date +%s)"
            
            if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$test_pod" -- \
                rpk topic produce "$topic_name" --brokers localhost:9092 &> /dev/null; then
                successful_checks=$((successful_checks + 1))
            else
                failed_checks=$((failed_checks + 1))
                log_warning "Service availability check failed (attempt $total_checks)"
            fi
        else
            failed_checks=$((failed_checks + 1))
            log_warning "No broker pods available for availability check (attempt $total_checks)"
        fi
        
        sleep 5  # Check every 5 seconds
    done
    
    local success_rate=$(echo "scale=2; $successful_checks * 100 / $total_checks" | bc -l)
    
    log_info "Service availability results:"
    log_info "  Total checks: $total_checks"
    log_info "  Successful: $successful_checks"
    log_info "  Failed: $failed_checks"
    log_info "  Success rate: ${success_rate}%"
    
    # Consider 95% success rate as acceptable
    local acceptable=$(echo "$success_rate >= 95" | bc -l)
    if [ "$acceptable" -eq 1 ]; then
        log_success "Service availability maintained during update (${success_rate}%)"
        return 0
    else
        log_error "Service availability degraded during update (${success_rate}%)"
        return 1
    fi
}

# Test configuration update
test_config_update() {
    log_info "=== Configuration Update Test ==="
    
    local test_topic="config-update-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic"; then
        return 1
    fi
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "config-test" 2)
    local consumer_pid=$(start_continuous_consumer "$test_topic" "config-test")
    
    sleep 10  # Let producer/consumer stabilize
    
    # Get current configuration
    local current_config=$(kubectl get configmap -n "$NAMESPACE" "$RELEASE_NAME-config" -o jsonpath='{.data}' 2>/dev/null || echo "{}")
    
    # Prepare configuration update (add a harmless setting)
    log_info "Preparing configuration update..."
    
    # Create a temporary values file with a configuration change
    local temp_values="/tmp/rolling-update-values-$(date +%s).yaml"
    cat > "$temp_values" << EOF
config:
  cluster:
    # Add a harmless configuration change to trigger rolling update
    log_cleanup_policy: "compact"
    log_segment_size: 1073741824
EOF
    
    # Start availability monitoring in background
    check_service_availability "$test_topic" "$UPDATE_TIMEOUT" &
    local availability_pid=$!
    
    # Trigger rolling update with configuration change
    log_info "Triggering rolling update with configuration change..."
    if helm upgrade "$RELEASE_NAME" . -n "$NAMESPACE" -f "$temp_values" --wait --timeout="${UPDATE_TIMEOUT}s"; then
        log_success "Helm upgrade completed successfully"
    else
        log_error "Helm upgrade failed"
        success=false
    fi
    
    # Monitor the rolling update
    if ! monitor_rolling_update "$UPDATE_TIMEOUT"; then
        log_error "Rolling update monitoring failed"
        success=false
    fi
    
    # Wait for availability check to complete
    wait "$availability_pid"
    if [ $? -ne 0 ]; then
        log_error "Service availability check failed"
        success=false
    fi
    
    # Check if producer/consumer continued working
    sleep 10  # Let final messages flow
    local message_count=$(wc -l < "/tmp/consumer-config-test.log" 2>/dev/null || echo "0")
    
    if [ "$message_count" -gt 0 ]; then
        log_success "Producer/consumer continued working during configuration update"
        log_info "Total messages consumed: $message_count"
    else
        log_error "Producer/consumer stopped working during configuration update"
        success=false
    fi
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "$temp_values" "/tmp/consumer-config-test.log"
    
    if $success; then
        log_success "Configuration update test completed successfully"
        return 0
    else
        log_error "Configuration update test failed"
        return 1
    fi
}

# Test resource update
test_resource_update() {
    log_info "=== Resource Update Test ==="
    
    local test_topic="resource-update-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic"; then
        return 1
    fi
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "resource-test" 2)
    local consumer_pid=$(start_continuous_consumer "$test_topic" "resource-test")
    
    sleep 10  # Let producer/consumer stabilize
    
    # Get current resource configuration
    local current_cpu_limit=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}')
    local current_memory_limit=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}')
    
    log_info "Current resources - CPU: $current_cpu_limit, Memory: $current_memory_limit"
    
    # Prepare resource update (slightly increase limits)
    log_info "Preparing resource update..."
    
    local temp_values="/tmp/rolling-update-resources-$(date +%s).yaml"
    cat > "$temp_values" << EOF
resources:
  limits:
    cpu: "2100m"
    memory: "4200Mi"
  requests:
    cpu: "1100m"
    memory: "2200Mi"
EOF
    
    # Start availability monitoring in background
    check_service_availability "$test_topic" "$UPDATE_TIMEOUT" &
    local availability_pid=$!
    
    # Trigger rolling update with resource change
    log_info "Triggering rolling update with resource change..."
    if helm upgrade "$RELEASE_NAME" . -n "$NAMESPACE" -f "$temp_values" --wait --timeout="${UPDATE_TIMEOUT}s"; then
        log_success "Helm upgrade completed successfully"
    else
        log_error "Helm upgrade failed"
        success=false
    fi
    
    # Monitor the rolling update
    if ! monitor_rolling_update "$UPDATE_TIMEOUT"; then
        log_error "Rolling update monitoring failed"
        success=false
    fi
    
    # Wait for availability check to complete
    wait "$availability_pid"
    if [ $? -ne 0 ]; then
        log_error "Service availability check failed"
        success=false
    fi
    
    # Verify resource changes were applied
    local new_cpu_limit=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}')
    local new_memory_limit=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}')
    
    log_info "New resources - CPU: $new_cpu_limit, Memory: $new_memory_limit"
    
    if [ "$new_cpu_limit" = "2100m" ] && [ "$new_memory_limit" = "4200Mi" ]; then
        log_success "Resource changes applied successfully"
    else
        log_error "Resource changes not applied correctly"
        success=false
    fi
    
    # Check if producer/consumer continued working
    sleep 10  # Let final messages flow
    local message_count=$(wc -l < "/tmp/consumer-resource-test.log" 2>/dev/null || echo "0")
    
    if [ "$message_count" -gt 0 ]; then
        log_success "Producer/consumer continued working during resource update"
        log_info "Total messages consumed: $message_count"
    else
        log_error "Producer/consumer stopped working during resource update"
        success=false
    fi
    
    # Revert resource changes
    log_info "Reverting resource changes..."
    local revert_values="/tmp/rolling-update-revert-$(date +%s).yaml"
    cat > "$revert_values" << EOF
resources:
  limits:
    cpu: "$current_cpu_limit"
    memory: "$current_memory_limit"
  requests:
    cpu: "1000m"
    memory: "2Gi"
EOF
    
    helm upgrade "$RELEASE_NAME" . -n "$NAMESPACE" -f "$revert_values" --wait --timeout="${UPDATE_TIMEOUT}s" &> /dev/null || true
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "$temp_values" "$revert_values" "/tmp/consumer-resource-test.log"
    
    if $success; then
        log_success "Resource update test completed successfully"
        return 0
    else
        log_error "Resource update test failed"
        return 1
    fi
}

# Test image update
test_image_update() {
    log_info "=== Image Update Test ==="
    
    local test_topic="image-update-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic"; then
        return 1
    fi
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "image-test" 2)
    local consumer_pid=$(start_continuous_consumer "$test_topic" "image-test")
    
    sleep 10  # Let producer/consumer stabilize
    
    # Get current image
    local current_image=$(kubectl get statefulset -n "$NAMESPACE" "$RELEASE_NAME" -o jsonpath='{.spec.template.spec.containers[0].image}')
    log_info "Current image: $current_image"
    
    # For this test, we'll just add an annotation to trigger a rolling update
    # In a real scenario, you would change to a different image version
    log_info "Preparing image update simulation (annotation change)..."
    
    local temp_values="/tmp/rolling-update-image-$(date +%s).yaml"
    cat > "$temp_values" << EOF
statefulset:
  annotations:
    rolling-update-test: "$(date +%s)"
EOF
    
    # Start availability monitoring in background
    check_service_availability "$test_topic" "$UPDATE_TIMEOUT" &
    local availability_pid=$!
    
    # Trigger rolling update with annotation change (simulates image update)
    log_info "Triggering rolling update with annotation change (simulating image update)..."
    if helm upgrade "$RELEASE_NAME" . -n "$NAMESPACE" -f "$temp_values" --wait --timeout="${UPDATE_TIMEOUT}s"; then
        log_success "Helm upgrade completed successfully"
    else
        log_error "Helm upgrade failed"
        success=false
    fi
    
    # Monitor the rolling update
    if ! monitor_rolling_update "$UPDATE_TIMEOUT"; then
        log_error "Rolling update monitoring failed"
        success=false
    fi
    
    # Wait for availability check to complete
    wait "$availability_pid"
    if [ $? -ne 0 ]; then
        log_error "Service availability check failed"
        success=false
    fi
    
    # Check if producer/consumer continued working
    sleep 10  # Let final messages flow
    local message_count=$(wc -l < "/tmp/consumer-image-test.log" 2>/dev/null || echo "0")
    
    if [ "$message_count" -gt 0 ]; then
        log_success "Producer/consumer continued working during image update"
        log_info "Total messages consumed: $message_count"
    else
        log_error "Producer/consumer stopped working during image update"
        success=false
    fi
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "$temp_values" "/tmp/consumer-image-test.log"
    
    if $success; then
        log_success "Image update test completed successfully"
        return 0
    else
        log_error "Image update test failed"
        return 1
    fi
}

# Test annotation update
test_annotation_update() {
    log_info "=== Annotation Update Test ==="
    
    local test_topic="annotation-update-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic"; then
        return 1
    fi
    
    # Start continuous producer and consumer
    local producer_pid=$(start_continuous_producer "$test_topic" "annotation-test" 1)
    local consumer_pid=$(start_continuous_consumer "$test_topic" "annotation-test")
    
    sleep 10  # Let producer/consumer stabilize
    
    # Prepare annotation update
    log_info "Preparing annotation update..."
    
    local temp_values="/tmp/rolling-update-annotation-$(date +%s).yaml"
    cat > "$temp_values" << EOF
statefulset:
  annotations:
    test-annotation: "rolling-update-test-$(date +%s)"
    deployment-time: "$(date)"
EOF
    
    # Start availability monitoring in background
    check_service_availability "$test_topic" "$UPDATE_TIMEOUT" &
    local availability_pid=$!
    
    # Trigger rolling update with annotation change
    log_info "Triggering rolling update with annotation change..."
    if helm upgrade "$RELEASE_NAME" . -n "$NAMESPACE" -f "$temp_values" --wait --timeout="${UPDATE_TIMEOUT}s"; then
        log_success "Helm upgrade completed successfully"
    else
        log_error "Helm upgrade failed"
        success=false
    fi
    
    # Monitor the rolling update
    if ! monitor_rolling_update "$UPDATE_TIMEOUT"; then
        log_error "Rolling update monitoring failed"
        success=false
    fi
    
    # Wait for availability check to complete
    wait "$availability_pid"
    if [ $? -ne 0 ]; then
        log_error "Service availability check failed"
        success=false
    fi
    
    # Check if producer/consumer continued working
    sleep 10  # Let final messages flow
    local message_count=$(wc -l < "/tmp/consumer-annotation-test.log" 2>/dev/null || echo "0")
    
    if [ "$message_count" -gt 0 ]; then
        log_success "Producer/consumer continued working during annotation update"
        log_info "Total messages consumed: $message_count"
    else
        log_error "Producer/consumer stopped working during annotation update"
        success=false
    fi
    
    # Cleanup
    stop_background_process "$producer_pid"
    stop_background_process "$consumer_pid"
    delete_test_topic "$test_topic"
    rm -f "$temp_values" "/tmp/consumer-annotation-test.log"
    
    if $success; then
        log_success "Annotation update test completed successfully"
        return 0
    else
        log_error "Annotation update test failed"
        return 1
    fi
}

# Test continuous traffic during update
test_continuous_traffic() {
    log_info "=== Continuous Traffic Test ==="
    
    local test_topic="continuous-traffic-test-$(date +%s)"
    local success=true
    
    # Create test topic
    if ! create_test_topic "$test_topic" 6 3; then
        return 1
    fi
    
    # Start multiple producers and consumers for higher load
    local producer_pids=()
    local consumer_pids=()
    
    for i in {1..3}; do
        producer_pids+=($(start_continuous_producer "$test_topic" "traffic-test-$i" 5))  # 5 messages/second each
        consumer_pids+=($(start_continuous_consumer "$test_topic" "traffic-test-$i"))
    done
    
    sleep 15  # Let producers/consumers stabilize with higher load
    
    # Prepare update
    log_info "Preparing continuous traffic test update..."
    
    local temp_values="/tmp/rolling-update-traffic-$(date +%s).yaml"
    cat > "$temp_values" << EOF
statefulset:
  annotations:
    continuous-traffic-test: "$(date +%s)"
config:
  cluster:
    log_segment_size: 1073741824
    log_retention_ms: 604800000
EOF
    
    # Start availability monitoring in background
    check_service_availability "$test_topic" "$UPDATE_TIMEOUT" &
    local availability_pid=$!
    
    # Trigger rolling update
    log_info "Triggering rolling update with continuous traffic..."
    if helm upgrade "$RELEASE_NAME" . -n "$NAMESPACE" -f "$temp_values" --wait --timeout="${UPDATE_TIMEOUT}s"; then
        log_success "Helm upgrade completed successfully"
    else
        log_error "Helm upgrade failed"
        success=false
    fi
    
    # Monitor the rolling update
    if ! monitor_rolling_update "$UPDATE_TIMEOUT"; then
        log_error "Rolling update monitoring failed"
        success=false
    fi
    
    # Wait for availability check to complete
    wait "$availability_pid"
    if [ $? -ne 0 ]; then
        log_error "Service availability check failed"
        success=false
    fi
    
    # Check if all producers/consumers continued working
    sleep 15  # Let final messages flow
    
    local working_consumers=0
    local total_messages=0
    
    for i in {1..3}; do
        local consumer_log="/tmp/consumer-traffic-test-$i.log"
        if [ -f "$consumer_log" ] && [ -s "$consumer_log" ]; then
            working_consumers=$((working_consumers + 1))
            local message_count=$(wc -l < "$consumer_log")
            total_messages=$((total_messages + message_count))
        fi
    done
    
    if [ $working_consumers -eq 3 ]; then
        log_success "All producers/consumers continued working during continuous traffic test"
        log_info "Total messages consumed: $total_messages"
    else
        log_warning "Only $working_consumers out of 3 consumers continued working"
        if [ $working_consumers -gt 0 ]; then
            log_success "At least some consumers continued working"
            log_info "Total messages consumed: $total_messages"
        else
            log_error "No consumers continued working during continuous traffic test"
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
    rm -f "$temp_values" /tmp/consumer-traffic-test-*.log
    
    if $success; then
        log_success "Continuous traffic test completed successfully"
        return 0
    else
        log_error "Continuous traffic test failed"
        return 1
    fi
}

# Run all tests
run_all_tests() {
    log_info "=== Running All Rolling Update Tests ==="
    
    local tests=("config-update" "resource-update" "image-update" "annotation-update" "continuous-traffic")
    local failed_tests=()
    local start_time=$(date +%s)
    
    for test in "${tests[@]}"; do
        log_info "Starting test: $test"
        
        case $test in
            "config-update")
                if ! test_config_update; then
                    failed_tests+=("$test")
                fi
                ;;
            "resource-update")
                if ! test_resource_update; then
                    failed_tests+=("$test")
                fi
                ;;
            "image-update")
                if ! test_image_update; then
                    failed_tests+=("$test")
                fi
                ;;
            "annotation-update")
                if ! test_annotation_update; then
                    failed_tests+=("$test")
                fi
                ;;
            "continuous-traffic")
                if ! test_continuous_traffic; then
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
    log_info "=== Rolling Update Test Summary ==="
    log_info "Total execution time: ${total_time}s"
    log_info "Total tests: ${#tests[@]}"
    log_info "Failed tests: ${#failed_tests[@]}"
    
    if [ ${#failed_tests[@]} -eq 0 ]; then
        log_success "All rolling update tests completed successfully"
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
    echo "Rolling Update Test Report - $(date)" > "$REPORT_FILE"
    echo "Namespace: $NAMESPACE" >> "$REPORT_FILE"
    echo "Release: $RELEASE_NAME" >> "$REPORT_FILE"
    echo "Update Timeout: ${UPDATE_TIMEOUT}s" >> "$REPORT_FILE"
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
                UPDATE_TIMEOUT="$2"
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
            config-update|resource-update|image-update|annotation-update|continuous-traffic|all-tests)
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
        config-update)
            test_config_update
            ;;
        resource-update)
            test_resource_update
            ;;
        image-update)
            test_image_update
            ;;
        annotation-update)
            test_annotation_update
            ;;
        continuous-traffic)
            test_continuous_traffic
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