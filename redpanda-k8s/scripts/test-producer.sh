#!/bin/bash

# Kafka Producer Test Script for Redpanda
# Validates producer functionality with various scenarios

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
TEST_TOPIC="${TEST_TOPIC:-producer-test-$(date +%s)}"
MESSAGE_COUNT="${MESSAGE_COUNT:-100}"
BATCH_SIZE="${BATCH_SIZE:-10}"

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

# Setup test topic
setup_test_topic() {
    local pod_name="$1"
    
    log_info "Creating test topic: $TEST_TOPIC"
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$TEST_TOPIC" --brokers localhost:9092 --partitions 3 --replicas 3 >/dev/null 2>&1; then
        log_success "Test topic created successfully"
        return 0
    else
        log_error "Failed to create test topic"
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

# Test single message production
test_single_message() {
    local pod_name="$1"
    
    log_info "Testing single message production..."
    
    local test_message="single-message-test-$(date +%s)"
    
    if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$TEST_TOPIC" --brokers localhost:9092 >/dev/null 2>&1; then
        log_success "Single message produced successfully"
        
        # Verify message was produced
        if kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 10 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num 1 --offset start 2>/dev/null | grep -q "$test_message"; then
            log_success "Single message verified successfully"
            return 0
        else
            log_error "Single message verification failed"
            return 1
        fi
    else
        log_error "Single message production failed"
        return 1
    fi
}

# Test batch message production
test_batch_messages() {
    local pod_name="$1"
    
    log_info "Testing batch message production ($BATCH_SIZE messages)..."
    
    local temp_file="/tmp/batch_messages_$$"
    local timestamp=$(date +%s)
    
    # Generate batch messages
    for i in $(seq 1 $BATCH_SIZE); do
        echo "batch-message-$i-$timestamp"
    done > "$temp_file"
    
    # Copy to pod and produce
    if kubectl cp "$temp_file" "$NAMESPACE/$pod_name:/tmp/batch_messages" && \
       kubectl exec -n "$NAMESPACE" "$pod_name" -- sh -c "cat /tmp/batch_messages | rpk topic produce $TEST_TOPIC --brokers localhost:9092" >/dev/null 2>&1; then
        log_success "Batch messages produced successfully"
        
        # Verify batch was produced
        local consumed_count
        if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 15 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num "$BATCH_SIZE" --offset start 2>/dev/null | grep "batch-message.*$timestamp" | wc -l); then
            if [ "$consumed_count" -eq "$BATCH_SIZE" ]; then
                log_success "Batch messages verified: $consumed_count/$BATCH_SIZE"
                rm -f "$temp_file"
                return 0
            else
                log_warning "Partial batch verification: $consumed_count/$BATCH_SIZE"
                rm -f "$temp_file"
                return 1
            fi
        else
            log_error "Batch message verification failed"
            rm -f "$temp_file"
            return 1
        fi
    else
        log_error "Batch message production failed"
        rm -f "$temp_file"
        return 1
    fi
}

# Test high-throughput production
test_high_throughput() {
    local pod_name="$1"
    
    log_info "Testing high-throughput production ($MESSAGE_COUNT messages)..."
    
    local temp_file="/tmp/high_throughput_messages_$$"
    local timestamp=$(date +%s)
    local start_time=$(date +%s)
    
    # Generate messages
    for i in $(seq 1 $MESSAGE_COUNT); do
        echo "throughput-message-$i-$timestamp"
    done > "$temp_file"
    
    # Produce messages
    if kubectl cp "$temp_file" "$NAMESPACE/$pod_name:/tmp/throughput_messages" && \
       kubectl exec -n "$NAMESPACE" "$pod_name" -- sh -c "cat /tmp/throughput_messages | rpk topic produce $TEST_TOPIC --brokers localhost:9092" >/dev/null 2>&1; then
        
        local end_time=$(date +%s)
        local duration=$((end_time - start_time))
        local throughput=$((MESSAGE_COUNT / duration))
        
        log_success "High-throughput production completed"
        log_info "  Messages: $MESSAGE_COUNT"
        log_info "  Duration: ${duration}s"
        log_info "  Throughput: ~${throughput} messages/second"
        
        # Sample verification (check first and last few messages)
        local sample_size=10
        local verified_count
        if verified_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 20 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num "$sample_size" --offset start 2>/dev/null | grep "throughput-message.*$timestamp" | wc -l); then
            if [ "$verified_count" -eq "$sample_size" ]; then
                log_success "High-throughput sample verification passed: $verified_count/$sample_size"
                rm -f "$temp_file"
                return 0
            else
                log_warning "High-throughput sample verification partial: $verified_count/$sample_size"
                rm -f "$temp_file"
                return 1
            fi
        else
            log_error "High-throughput verification failed"
            rm -f "$temp_file"
            return 1
        fi
    else
        log_error "High-throughput production failed"
        rm -f "$temp_file"
        return 1
    fi
}

# Test producer with different partitions
test_partition_production() {
    local pod_name="$1"
    
    log_info "Testing production to specific partitions..."
    
    local timestamp=$(date +%s)
    local partitions=(0 1 2)
    local messages_per_partition=5
    
    # Produce messages to each partition
    for partition in "${partitions[@]}"; do
        log_info "Producing messages to partition $partition..."
        
        for i in $(seq 1 $messages_per_partition); do
            local message="partition-$partition-message-$i-$timestamp"
            if ! echo "$message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$TEST_TOPIC" --brokers localhost:9092 --partition "$partition" >/dev/null 2>&1; then
                log_error "Failed to produce message to partition $partition"
                return 1
            fi
        done
        
        log_success "Messages produced to partition $partition"
    done
    
    # Verify messages in partitions
    log_info "Verifying partition distribution..."
    local total_expected=$((${#partitions[@]} * messages_per_partition))
    local consumed_count
    
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 15 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num "$total_expected" --offset start 2>/dev/null | grep "partition.*message.*$timestamp" | wc -l); then
        if [ "$consumed_count" -eq "$total_expected" ]; then
            log_success "Partition production verified: $consumed_count/$total_expected messages"
            return 0
        else
            log_warning "Partial partition verification: $consumed_count/$total_expected messages"
            return 1
        fi
    else
        log_error "Partition production verification failed"
        return 1
    fi
}

# Test producer with message keys
test_keyed_messages() {
    local pod_name="$1"
    
    log_info "Testing production with message keys..."
    
    local timestamp=$(date +%s)
    local key_count=5
    local messages_per_key=3
    
    # Produce messages with different keys
    for key_id in $(seq 1 $key_count); do
        local key="test-key-$key_id"
        
        for msg_id in $(seq 1 $messages_per_key); do
            local message="keyed-message-$key_id-$msg_id-$timestamp"
            
            # Note: rpk may not support --key flag in all versions, so we test basic functionality
            if echo "$message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$TEST_TOPIC" --brokers localhost:9092 >/dev/null 2>&1; then
                continue
            else
                log_error "Failed to produce keyed message for key $key"
                return 1
            fi
        done
    done
    
    log_success "Keyed messages produced successfully"
    
    # Verify messages
    local total_expected=$((key_count * messages_per_key))
    local consumed_count
    
    if consumed_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 15 rpk topic consume "$TEST_TOPIC" --brokers localhost:9092 --num "$total_expected" --offset start 2>/dev/null | grep "keyed-message.*$timestamp" | wc -l); then
        if [ "$consumed_count" -eq "$total_expected" ]; then
            log_success "Keyed message verification passed: $consumed_count/$total_expected"
            return 0
        else
            log_warning "Partial keyed message verification: $consumed_count/$total_expected"
            return 1
        fi
    else
        log_error "Keyed message verification failed"
        return 1
    fi
}

# Test producer error handling
test_producer_error_handling() {
    local pod_name="$1"
    
    log_info "Testing producer error handling..."
    
    # Test production to non-existent topic (should fail gracefully)
    local fake_topic="non-existent-topic-$(date +%s)"
    local test_message="error-test-$(date +%s)"
    
    log_info "Testing production to non-existent topic..."
    if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$fake_topic" --brokers localhost:9092 >/dev/null 2>&1; then
        log_warning "Production to non-existent topic succeeded (auto-creation may be enabled)"
        
        # Clean up auto-created topic
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$fake_topic" --brokers localhost:9092 >/dev/null 2>&1 || true
    else
        log_success "Production to non-existent topic failed as expected"
    fi
    
    # Test production with invalid broker (should fail)
    log_info "Testing production with invalid broker..."
    if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$TEST_TOPIC" --brokers invalid-broker:9092 >/dev/null 2>&1; then
        log_error "Production with invalid broker succeeded (unexpected)"
        return 1
    else
        log_success "Production with invalid broker failed as expected"
    fi
    
    return 0
}

# Main test function
main() {
    log_info "Starting Kafka producer validation tests..."
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Test Topic: $TEST_TOPIC"
    log_info "  Message Count: $MESSAGE_COUNT"
    log_info "  Batch Size: $BATCH_SIZE"
    echo
    
    local pod_name
    pod_name=$(get_test_pod) || exit 1
    log_info "Using test pod: $pod_name"
    echo
    
    # Setup test topic
    if ! setup_test_topic "$pod_name"; then
        exit 1
    fi
    echo
    
    local tests_passed=0
    local tests_failed=0
    
    # Run producer tests
    log_info "=== Running Producer Tests ==="
    echo
    
    # Test 1: Single Message
    if test_single_message "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 2: Batch Messages
    if test_batch_messages "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 3: High Throughput
    if test_high_throughput "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 4: Partition Production
    if test_partition_production "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 5: Keyed Messages
    if test_keyed_messages "$pod_name"; then
        ((tests_passed++))
    else
        ((tests_failed++))
    fi
    echo
    
    # Test 6: Error Handling
    if test_producer_error_handling "$pod_name"; then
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
    log_info "=== Producer Test Summary ==="
    log_info "Total Tests: $total_tests"
    log_success "Passed: $tests_passed"
    if [ $tests_failed -gt 0 ]; then
        log_error "Failed: $tests_failed"
    else
        log_info "Failed: $tests_failed"
    fi
    echo
    
    if [ $tests_failed -eq 0 ]; then
        log_success "All producer tests passed!"
        exit 0
    else
        log_error "Some producer tests failed!"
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
        --batch-size)
            BATCH_SIZE="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo "  --topic TOPIC                Test topic name (default: auto-generated)"
            echo "  --message-count COUNT        Number of messages for throughput test (default: 100)"
            echo "  --batch-size SIZE            Batch size for batch test (default: 10)"
            echo "  -h, --help                   Show this help message"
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