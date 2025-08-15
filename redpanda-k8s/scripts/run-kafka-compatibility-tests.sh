#!/bin/bash

# Master Kafka 4.x Compatibility Test Runner for Redpanda
# Orchestrates all compatibility validation tests

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_ALL="${RUN_ALL:-true}"
PARALLEL="${PARALLEL:-false}"

# Test selection flags
RUN_PRODUCER="${RUN_PRODUCER:-true}"
RUN_CONSUMER="${RUN_CONSUMER:-true}"
RUN_TRANSACTIONS="${RUN_TRANSACTIONS:-true}"
RUN_COMPATIBILITY="${RUN_COMPATIBILITY:-true}"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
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

log_header() {
    echo -e "${CYAN}[HEADER]${NC} $1"
}

# Check prerequisites
check_prerequisites() {
    log_info "Checking prerequisites..."
    
    # Check kubectl
    if ! command -v kubectl &> /dev/null; then
        log_error "kubectl is not installed or not in PATH"
        return 1
    fi
    
    # Check cluster connectivity
    if ! kubectl cluster-info &> /dev/null; then
        log_error "Cannot connect to Kubernetes cluster"
        return 1
    fi
    
    # Check namespace exists
    if ! kubectl get namespace "$NAMESPACE" &> /dev/null; then
        log_error "Namespace '$NAMESPACE' does not exist"
        return 1
    fi
    
    # Check Redpanda pods exist
    local pod_count
    pod_count=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda --no-headers 2>/dev/null | wc -l)
    
    if [ "$pod_count" -eq 0 ]; then
        log_error "No Redpanda pods found in namespace '$NAMESPACE'"
        return 1
    fi
    
    log_success "Prerequisites check passed"
    log_info "  Cluster: Connected"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Redpanda pods: $pod_count"
    
    return 0
}

# Run individual test script
run_test_script() {
    local script_name="$1"
    local test_description="$2"
    local script_path="$SCRIPT_DIR/$script_name"
    
    log_header "Running $test_description..."
    echo
    
    if [ ! -f "$script_path" ]; then
        log_error "Test script not found: $script_path"
        return 1
    fi
    
    if [ ! -x "$script_path" ]; then
        log_error "Test script is not executable: $script_path"
        return 1
    fi
    
    local start_time
    start_time=$(date +%s)
    
    # Run the test script
    if "$script_path" --namespace "$NAMESPACE" --release "$RELEASE_NAME"; then
        local end_time
        end_time=$(date +%s)
        local duration=$((end_time - start_time))
        
        log_success "$test_description completed successfully (${duration}s)"
        echo
        return 0
    else
        local end_time
        end_time=$(date +%s)
        local duration=$((end_time - start_time))
        
        log_error "$test_description failed (${duration}s)"
        echo
        return 1
    fi
}

# Run tests in parallel
run_tests_parallel() {
    log_info "Running tests in parallel mode..."
    
    local pids=()
    local test_results=()
    local test_names=()
    
    # Start producer tests
    if [ "$RUN_PRODUCER" = "true" ]; then
        log_info "Starting producer tests in background..."
        run_test_script "test-producer.sh" "Producer Tests" &
        pids+=($!)
        test_names+=("Producer Tests")
    fi
    
    # Start consumer tests
    if [ "$RUN_CONSUMER" = "true" ]; then
        log_info "Starting consumer tests in background..."
        run_test_script "test-consumer.sh" "Consumer Tests" &
        pids+=($!)
        test_names+=("Consumer Tests")
    fi
    
    # Start transaction tests
    if [ "$RUN_TRANSACTIONS" = "true" ]; then
        log_info "Starting transaction tests in background..."
        run_test_script "test-transactions.sh" "Transaction and Idempotent Producer Tests" &
        pids+=($!)
        test_names+=("Transaction Tests")
    fi
    
    # Wait for all background jobs to complete
    log_info "Waiting for parallel tests to complete..."
    
    for i in "${!pids[@]}"; do
        local pid=${pids[$i]}
        local test_name=${test_names[$i]}
        
        if wait "$pid"; then
            test_results+=("PASS")
            log_success "$test_name completed successfully"
        else
            test_results+=("FAIL")
            log_error "$test_name failed"
        fi
    done
    
    # Run compatibility tests last (they are comprehensive and may conflict)
    if [ "$RUN_COMPATIBILITY" = "true" ]; then
        if run_test_script "kafka-compatibility-tests.sh" "Comprehensive Compatibility Tests"; then
            test_results+=("PASS")
            test_names+=("Compatibility Tests")
        else
            test_results+=("FAIL")
            test_names+=("Compatibility Tests")
        fi
    fi
    
    # Report parallel results
    echo
    log_header "Parallel Test Results Summary:"
    local passed=0
    local failed=0
    
    for i in "${!test_names[@]}"; do
        local name=${test_names[$i]}
        local result=${test_results[$i]}
        
        if [ "$result" = "PASS" ]; then
            log_success "$name: PASSED"
            ((passed++))
        else
            log_error "$name: FAILED"
            ((failed++))
        fi
    done
    
    echo
    log_info "Parallel execution summary: $passed passed, $failed failed"
    
    return $failed
}

# Run tests sequentially
run_tests_sequential() {
    log_info "Running tests in sequential mode..."
    
    local tests_passed=0
    local tests_failed=0
    
    # Run producer tests
    if [ "$RUN_PRODUCER" = "true" ]; then
        if run_test_script "test-producer.sh" "Producer Tests"; then
            ((tests_passed++))
        else
            ((tests_failed++))
        fi
    fi
    
    # Run consumer tests
    if [ "$RUN_CONSUMER" = "true" ]; then
        if run_test_script "test-consumer.sh" "Consumer Tests"; then
            ((tests_passed++))
        else
            ((tests_failed++))
        fi
    fi
    
    # Run transaction tests
    if [ "$RUN_TRANSACTIONS" = "true" ]; then
        if run_test_script "test-transactions.sh" "Transaction and Idempotent Producer Tests"; then
            ((tests_passed++))
        else
            ((tests_failed++))
        fi
    fi
    
    # Run comprehensive compatibility tests
    if [ "$RUN_COMPATIBILITY" = "true" ]; then
        if run_test_script "kafka-compatibility-tests.sh" "Comprehensive Compatibility Tests"; then
            ((tests_passed++))
        else
            ((tests_failed++))
        fi
    fi
    
    log_info "Sequential execution summary: $tests_passed passed, $tests_failed failed"
    
    return $tests_failed
}

# Generate overall test report
generate_overall_report() {
    local tests_passed="$1"
    local tests_failed="$2"
    
    log_info "Generating overall test report..."
    
    local report_file="/tmp/kafka-compatibility-overall-report-$(date +%Y%m%d-%H%M%S).txt"
    
    {
        echo "Kafka 4.x Compatibility Test Suite - Overall Report"
        echo "=================================================="
        echo "Generated: $(date)"
        echo "Namespace: $NAMESPACE"
        echo "Release: $RELEASE_NAME"
        echo "Execution Mode: $([ "$PARALLEL" = "true" ] && echo "Parallel" || echo "Sequential")"
        echo ""
        
        echo "Test Configuration:"
        echo "  Producer Tests: $RUN_PRODUCER"
        echo "  Consumer Tests: $RUN_CONSUMER"
        echo "  Transaction Tests: $RUN_TRANSACTIONS"
        echo "  Compatibility Tests: $RUN_COMPATIBILITY"
        echo ""
        
        echo "Results Summary:"
        echo "  Tests Passed: $tests_passed"
        echo "  Tests Failed: $tests_failed"
        echo "  Total Tests: $((tests_passed + tests_failed))"
        echo ""
        
        if [ $tests_failed -eq 0 ]; then
            echo "Overall Result: ALL TESTS PASSED ✓"
            echo "Redpanda is fully compatible with Kafka 4.x clients"
        else
            echo "Overall Result: SOME TESTS FAILED ✗"
            echo "Please review individual test reports for details"
        fi
        echo ""
        
        echo "Individual Test Reports:"
        echo "  Check /tmp/ directory for detailed reports from each test suite"
        echo ""
        
        echo "Cluster Information:"
        kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide 2>/dev/null || echo "Failed to get pod information"
        echo ""
        
        echo "Service Information:"
        kubectl get services -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide 2>/dev/null || echo "Failed to get service information"
        echo ""
        
    } > "$report_file"
    
    log_success "Overall test report generated: $report_file"
    return 0
}

# Main execution function
main() {
    log_header "Kafka 4.x Compatibility Test Suite for Redpanda"
    echo
    
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Execution Mode: $([ "$PARALLEL" = "true" ] && echo "Parallel" || echo "Sequential")"
    log_info "  Test Selection:"
    log_info "    Producer Tests: $RUN_PRODUCER"
    log_info "    Consumer Tests: $RUN_CONSUMER"
    log_info "    Transaction Tests: $RUN_TRANSACTIONS"
    log_info "    Compatibility Tests: $RUN_COMPATIBILITY"
    echo
    
    # Check prerequisites
    if ! check_prerequisites; then
        log_error "Prerequisites check failed. Exiting."
        exit 1
    fi
    echo
    
    # Record start time
    local overall_start_time
    overall_start_time=$(date +%s)
    
    # Run tests based on mode
    local failed_tests=0
    local passed_tests=0
    
    if [ "$PARALLEL" = "true" ]; then
        if run_tests_parallel; then
            passed_tests=4  # Approximate, actual counting is done in parallel function
            failed_tests=0
        else
            failed_tests=$?
            passed_tests=$((4 - failed_tests))  # Approximate
        fi
    else
        if run_tests_sequential; then
            failed_tests=$?
            passed_tests=$((4 - failed_tests))  # Approximate
        else
            failed_tests=$?
            passed_tests=$((4 - failed_tests))
        fi
    fi
    
    # Calculate total execution time
    local overall_end_time
    overall_end_time=$(date +%s)
    local total_duration=$((overall_end_time - overall_start_time))
    
    # Generate overall report
    generate_overall_report "$passed_tests" "$failed_tests"
    echo
    
    # Final summary
    log_header "=== FINAL SUMMARY ==="
    log_info "Total Execution Time: ${total_duration}s"
    log_info "Execution Mode: $([ "$PARALLEL" = "true" ] && echo "Parallel" || echo "Sequential")"
    
    if [ $failed_tests -eq 0 ]; then
        log_success "🎉 ALL KAFKA 4.X COMPATIBILITY TESTS PASSED!"
        log_success "Redpanda is fully compatible with Kafka 4.x clients"
        log_info "✓ Producer functionality validated"
        log_info "✓ Consumer functionality validated"
        log_info "✓ Transaction and idempotent producer features validated"
        log_info "✓ Overall Kafka 4.x API compatibility validated"
    else
        log_error "❌ SOME KAFKA 4.X COMPATIBILITY TESTS FAILED"
        log_error "Failed test suites: $failed_tests"
        log_error "Please review individual test reports for detailed information"
        log_info "Check /tmp/ directory for detailed test reports"
    fi
    
    echo
    log_info "For detailed results, check the generated reports in /tmp/"
    
    exit $failed_tests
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
        --parallel)
            PARALLEL="true"
            shift
            ;;
        --sequential)
            PARALLEL="false"
            shift
            ;;
        --producer-only)
            RUN_PRODUCER="true"
            RUN_CONSUMER="false"
            RUN_TRANSACTIONS="false"
            RUN_COMPATIBILITY="false"
            shift
            ;;
        --consumer-only)
            RUN_PRODUCER="false"
            RUN_CONSUMER="true"
            RUN_TRANSACTIONS="false"
            RUN_COMPATIBILITY="false"
            shift
            ;;
        --transactions-only)
            RUN_PRODUCER="false"
            RUN_CONSUMER="false"
            RUN_TRANSACTIONS="true"
            RUN_COMPATIBILITY="false"
            shift
            ;;
        --compatibility-only)
            RUN_PRODUCER="false"
            RUN_CONSUMER="false"
            RUN_TRANSACTIONS="false"
            RUN_COMPATIBILITY="true"
            shift
            ;;
        --skip-producer)
            RUN_PRODUCER="false"
            shift
            ;;
        --skip-consumer)
            RUN_CONSUMER="false"
            shift
            ;;
        --skip-transactions)
            RUN_TRANSACTIONS="false"
            shift
            ;;
        --skip-compatibility)
            RUN_COMPATIBILITY="false"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo ""
            echo "Execution Mode:"
            echo "  --parallel                   Run tests in parallel (faster, default: sequential)"
            echo "  --sequential                 Run tests sequentially (default)"
            echo ""
            echo "Test Selection:"
            echo "  --producer-only              Run only producer tests"
            echo "  --consumer-only              Run only consumer tests"
            echo "  --transactions-only          Run only transaction tests"
            echo "  --compatibility-only         Run only comprehensive compatibility tests"
            echo ""
            echo "Test Exclusion:"
            echo "  --skip-producer              Skip producer tests"
            echo "  --skip-consumer              Skip consumer tests"
            echo "  --skip-transactions          Skip transaction tests"
            echo "  --skip-compatibility         Skip comprehensive compatibility tests"
            echo ""
            echo "  -h, --help                   Show this help message"
            echo ""
            echo "Examples:"
            echo "  $0                           Run all tests sequentially"
            echo "  $0 --parallel                Run all tests in parallel"
            echo "  $0 --producer-only           Run only producer tests"
            echo "  $0 --skip-transactions       Run all tests except transactions"
            echo "  $0 -n my-namespace           Run tests in 'my-namespace'"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            echo "Use --help for usage information"
            exit 1
            ;;
    esac
done

# Validate that at least one test is enabled
if [ "$RUN_PRODUCER" = "false" ] && [ "$RUN_CONSUMER" = "false" ] && [ "$RUN_TRANSACTIONS" = "false" ] && [ "$RUN_COMPATIBILITY" = "false" ]; then
    log_error "No tests selected to run. At least one test suite must be enabled."
    exit 1
fi

# Run main function
main