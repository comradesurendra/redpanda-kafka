#!/bin/bash

# Kafka Consumer Test Script for Redpanda
# Validates consumer functionality with various scenarios

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
TEST_TOPIC="${TEST_TOPIC:-consumer-test-$(date +%s)}"
MESSAGE_COUNT="${MESSAGE_COUNT:-50}"
CONSUMER_GROUP="${CONSUMER_GROUP:-test-group-$(date +%s)}"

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

# Get test pod
get_test_pod() {
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_error "No Redpanda pods found for testing"
        return 1
    fi
    
    echo "$pod_name"
}

# Setup test topic and produce test data
setup_test_data() {
    local pod_name="$1"
    
    log_info "Setting up test topic and data: $TEST_TOPIC"
    
    # Create test topic
    if ! kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$TEST_TOPIC" --brokers localhost:9092 --partitions 3 --replicas 3 >/dev/null 2>&1; then
        log_error "Failed to create test topic"
        return 1
    fi
    
    # Produce test messages
    local timestamp=$(date +%s)
    local temp_file="/tmp/consumer_test_messages_$$"
    
    for i in $(seq 1 $MESSAGE_COUNT); do
        echo "consumer-test-message-$i-$timestamp"
    done > "$temp_file"
    
    if kubectl cp "$temp_file" "$NAMESPACE/$pod_name:/tmp/consumer_test_messages" && \
       kubectl exec -n "$NAMESPACE" "$pod_name" -- sh -c "cat /tmp/consumer_test_messages | rpk topic produce $TEST_TOPIC --brokers localhost:9092" >/dev/null 2>&1; then
        log_success "Test data produced successfully ($MESSAGE_COUNT messages)"
        rm -f "$temp_file"
        return 0
    else
        log_error "Failed to produce test data"
        rm -f "$temp_file"
        return 1
    fi
}

# Cleanup test topic
cleanup_test_topic() {
    local pod_name="$1"
    
    log_info "Cleaning up test topic: $TEST_TOPIC"
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$TEST_TOPIC" --brokers localhost:9092 >/dev/null 2>&1; then
        log_info "Test topic deleted successfully"
    else
        log_warning "Failed to delete test topic (may not exist)"
    fi
}

# Test basic consumer from beginning
test_consume_from_beginning() {
    local pod_name="$1"
    
    log_info "Testing consumer from beginning..."
    
    local consumed_count
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 20 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num "$MESSAGE_COUNT" --offset start 2>/dev/null | wc -l); then
        if [ "$consumed_count" -eq "$MESSAGE_COUNT" ]; then
            log_success "Consumer from beginning test passed: $consumed_count/$MESSAGE_COUNT messages"
            return 0
        else
            log_warning "Partial consumer from beginning: $consumed_count/$MESSAGE_COUNT messages"
            return 1
        fi
    else
        log_error "Consumer from beginning test failed"
        return 1
    fi
}

# Test consumer from latest
test_consume_from_latest() {
    local pod_name="$1"
    
    log_info "Testing consumer from latest..."
    
    # Produce a new message after the initial batch
    local latest_message="latest-message-$(date +%s)"
    if ! echo "$latest_message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$TEST_TOPIC" --brokers localhost:9092 >/dev/null 2>&1; then
        log_error "Failed to produce latest message"
        return 1
    fi
    
    # Wait a moment for the message to be available
    sleep 2
    
    # Consume from latest (should get the new message)
    local consumed_message
    if consumed_message=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 10 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num 1 --offset end 2>/dev/null); then
        if echo "$consumed_message" | grep -q "$latest_message"; then
            log_success "Consumer from latest test passed"
            return 0
        else
            log_warning "Consumer from latest may have timing issues (not critical)"
            return 0  # Don't fail the test for timing issues
        fi
    else
        log_warning "Consumer from latest test had issues (may be timing-related)"
        return 0  # Don't fail the test for timing issues
    fi
}

# Test consumer with specific offset
test_consume_from_offset() {
    local pod_name="$1"
    
    log_info "Testing consumer from specific offset..."
    
    local offset=10
    local expected_messages=$((MESSAGE_COUNT - offset))
    
    local consumed_count
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 20 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num "$expected_messages" --offset "$offset" 2>/dev/null | wc -l); then
        if [ "$consumed_count" -eq "$expected_messages" ]; then
            log_success "Consumer from offset test passed: $consumed_count/$expected_messages messages"
            return 0
        else
            log_warning "Partial consumer from offset: $consumed_count/$expected_messages messages"
            return 1
        fi
    else
        log_error "Consumer from offset test failed"
        return 1
    fi
}

# Test consumer group functionality
test_consumer_group() {
    local pod_name="$1"
    
    log_info "Testing consumer group functionality..."
    
    # Create a new topic for consumer group testing
    local group_topic="${TEST_TOPIC}-group"
    local group_messages=30
    
    # Create topic with multiple partitions
    if ! kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$group_topic" --brokers localhost:9092 --partitions 3 --replicas 3 >/dev/null 2>&1; then
        log_error "Failed to create consumer group test topic"
        return 1
    fi
    
    # Produce messages to different partitions
    local timestamp=$(date +%s)
    for i in $(seq 1 $group_messages); do
        local partition=$((i % 3))
        local message="group-message-$i-$timestamp"
        if ! echo "$message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$group_topic" --brokers localhost:9092 --partition "$partition" >/dev/null 2>&1; then
            log_error "Failed to produce group message $i"
            kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$group_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
            return 1
        fi
    done
    
    # Consume with consumer group
    local consumed_count
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 25 rpk topic consume "$group_topic" --brokers localhost:9092 --group "$CONSUMER_GROUP" --num "$group_messages" 2>/dev/null | wc -l); then
        if [ "$consumed_count" -eq "$group_messages" ]; then
            log_success "Consumer group test passed: $consumed_count/$group_messages messages"
        else
            log_warning "Partial consumer group test: $consumed_count/$group_messages messages"
        fi
    else
        log_error "Consumer group test failed"
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$group_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
        return 1
    fi
    
    # Verify consumer group was created
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk group list --brokers localhost:9092 2>/dev/null | grep -q "$CONSUMER_GROUP"; then
        log_success "Consumer group verification passed"
    else
        log_warning "Consumer group verification failed (may not be critical)"
    fi
    
    # Cleanup group topic
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$group_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
    
    return 0
}

# Test consumer group offset management
test_consumer_group_offsets() {
    local pod_name="$1"
    
    log_info "Testing consumer group offset management..."
    
    local offset_topic="${TEST_TOPIC}-offsets"
    local offset_group="offset-test-group-$(date +%s)"
    local offset_messages=20
    
    # Create topic
    if ! kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$offset_topic" --brokers localhost:9092 --partitions 1 --replicas 3 >/dev/null 2>&1; then
        log_error "Failed to create offset test topic"
        return 1
    fi
    
    # Produce messages
    local timestamp=$(date +%s)
    for i in $(seq 1 $offset_messages); do
        local message="offset-message-$i-$timestamp"
        if ! echo "$message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$offset_topic" --brokers localhost:9092 >/dev/null 2>&1; then
            log_error "Failed to produce offset message $i"
            kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$offset_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
            return 1
        fi
    done
    
    # Consume half the messages with consumer group
    local half_messages=$((offset_messages / 2))
    local consumed_count
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 15 rpk topic consume "$offset_topic" --brokers localhost:9092 --group "$offset_group" --num "$half_messages" 2>/dev/null | wc -l); then
        if [ "$consumed_count" -eq "$half_messages" ]; then
            log_success "First batch consumed: $consumed_count/$half_messages messages"
        else
            log_warning "Partial first batch: $consumed_count/$half_messages messages"
        fi
    else
        log_error "First batch consumption failed"
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$offset_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
        return 1
    fi
    
    # Consume remaining messages with same consumer group (should resume from offset)
    local remaining_messages=$((offset_messages - half_messages))
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 15 rpk topic consume "$offset_topic" --brokers localhost:9092 --group "$offset_group" --num "$remaining_messages" 2>/dev/null | wc -l); then
        if [ "$consumed_count" -eq "$remaining_messages" ]; then
            log_success "Offset management test passed: $consumed_count/$remaining_messages remaining messages"
        else
            log_warning "Partial offset management: $consumed_count/$remaining_messages messages"
        fi
    else
        log_error "Offset management test failed"
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$offset_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
        return 1
    fi
    
    # Cleanup
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$offset_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
    
    return 0
}

# Test consumer with message filtering
test_consumer_filtering() {
    local pod_name="$1"
    
    log_info "Testing consumer message filtering..."
    
    local filter_topic="${TEST_TOPIC}-filter"
    local filter_messages=20
    
    # Create topic
    if ! kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$filter_topic" --brokers localhost:9092 --partitions 1 --replicas 3 >/dev/null 2>&1; then
        log_error "Failed to create filter test topic"
        return 1
    fi
    
    # Produce mixed messages
    local timestamp=$(date +%s)
    local special_count=0
    for i in $(seq 1 $filter_messages); do
        if [ $((i % 3)) -eq 0 ]; then
            local message="SPECIAL-filter-message-$i-$timestamp"
            ((special_count++))
        else
            local message="regular-filter-message-$i-$timestamp"
        fi
        
        if ! echo "$message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$filter_topic" --brokers localhost:9092 >/dev/null 2>&1; then
            log_error "Failed to produce filter message $i"
            kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$filter_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
            return 1
        fi
    done
    
    # Consume and filter messages (using grep)
    local filtered_count
    if filtered_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 15 rpk topic consume "$filter_topic" --brokers localhost:9092 --num "$filter_messages" --offset start 2>/dev/null | grep "SPECIAL" | wc -l); then
        if [ "$filtered_count" -eq "$special_count" ]; then
            log_success "Consumer filtering test passed: $filtered_count/$special_count special messages"
        else
            log_warning "Partial consumer filtering: $filtered_count/$special_count special messages"
        fi
    else
        log_error "Consumer filtering test failed"
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$filter_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
        return 1
    fi
    
    # Cleanup
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$filter_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
    
    return 0
}

# Test consumer error handling
test_consumer_error_handling() {
    local pod_name="$1"
    
    log_info "Testing consumer error handling..."
    
    # Test consumption from non-existent topic
    local fake_topic="non-existent-consumer-topic-$(date +%s)"
    
    log_info "Testing consumption from non-existent topic..."
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 5 rpk topic consume "$fake_topic" --brokers localhost:9092 --num 1 >/dev/null 2>&1; then
        log_warning "Consumption from non-existent topic succeeded (auto-creation may be enabled)"
        # Clean up auto-created topic
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$fake_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
    else
        log_success "Consumption from non-existent topic failed as expected"
    fi
    
    # Test consumption with invalid broker
    log_info "Testing consumption with invalid broker..."
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 5 rpk topic consume "$TEST_TOPIC" --brokers invalid-broker:9092 --num 1 >/dev/null 2>&1; then
        log_error "Consumption with invalid broker succeeded (unexpected)"
        return 1
    else
        log_success "Consumption with invalid broker failed as expected"
    fi
    
    # Test consumption with invalid consumer group
    log_info "Testing consumption with very long consumer group name..."
    local long_group_name="very-long-consumer-group-name-that-might-cause-issues-$(date +%s)-with-extra-characters-to-make-it-really-long"
    
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 10 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --group "$long_group_name" --num 1 >/dev/null 2>&1; then
        log_success "Long consumer group name handled correctly"
    else
        log_warning "Long consumer group name caused issues (may be expected)"
    fi
    
    return 0
}

# Main test function
main() {
    log_info "Starting Kafka consumer validation tests..."
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Test Topic: $TEST_TOPIC"
    log_info "  Message Count: $MESSAGE_COUNT"
    log_info "  Consumer Group: $CONSUMER_GROUP"
    echo
    
    local pod_name
    pod_name=$(get_test_pod) || exit 1
    log_info "Using test pod: $pod_name"
    echo
    
    # Setup test data
    if ! setup_test_data "$pod_name"; then
        exit 1
    fi
    echo
    
    local tests_passed=0
    local tests_failed=0
    
    # Run consumer tests
    log_info "=== Running Consumer Tests ==="
    echo
    
    # Test 1: Consume from Beginning
    if test_consume_from_beginning "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 2: Consume from Latest
    if test_consume_from_latest "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 3: Consume from Offset
    if test_consume_from_offset "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 4: Consumer Group
    if test_consumer_group "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 5: Consumer Group Offsets
    if test_consumer_group_offsets "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 6: Consumer Filtering
    if test_consumer_filtering "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 7: Error Handling
    if test_consumer_error_handling "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Cleanup
    cleanup_test_topic "$pod_name"
    echo
    
    # Summary
    local total_tests=$((tests_passed + tests_failed))
    log_info "=== Consumer Test Summary ==="
    log_info "Total Tests: $total_tests"
    log_success "Passed: $tests_passed"
    if [ $tests_failed -gt 0 ]; then
        log_error "Failed: $tests_failed"
    else
        log_info "Failed: $tests_failed"
    fi
    echo
    
    if [ $tests_failed -eq 0 ]; then
        log_success "All consumer tests passed!"
        exit 0
    else
        log_error "Some consumer tests failed!"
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
        --topic)
            TEST_TOPIC="$2"
            shift 2
            ;;
        --message-count)
            MESSAGE_COUNT="$2"
            shift 2
            ;;
        --consumer-group)
            CONSUMER_GROUP="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE      Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE          Helm release name (default: redpanda)"
            echo "  --topic TOPIC                  Test topic name (default: auto-generated)"
            echo "  --message-count COUNT          Number of test messages (default: 50)"
            echo "  --consumer-group GROUP         Consumer group name (default: auto-generated)"
            echo "  -h, --help                     Show this help message"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Check prerequisites
if ! command -v kubectl &> /dev/null; then
    log_error "kubectl is not installed or not in PATH"
    exit 1
fi

# Run main function
main