#!/bin/bash

# High Availability and Failover Testing Master Script
# This script orchestrates all high availability and failover tests for Redpanda

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPORT_FILE="/tmp/ha-failover-master-report-$(date +%Y%m%d-%H%M%S).txt"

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

High Availability and Failover Testing Master Script for Redpanda

COMMANDS:
    chaos-tests             Run all chaos engineering tests
    failover-tests          Run all failover validation tests
    rebalancing-tests       Run all partition rebalancing tests
    rolling-update-tests    Run all rolling update tests
    comprehensive-tests     Run all HA and failover tests
    quick-tests            Run a subset of critical tests (faster)

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE_NAME      Helm release name (default: redpanda)
    -h, --help                      Show this help message

EXAMPLES:
    # Run all chaos engineering tests
    $0 chaos-tests

    # Run comprehensive HA and failover tests
    $0 comprehensive-tests

    # Run quick critical tests
    $0 quick-tests

    # Run tests in specific namespace
    $0 --namespace my-redpanda comprehensive-tests

EOF
}

# Prerequisites check
check_prerequisites() {
    log_info "Checking prerequisites for HA and failover testing..."
    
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
    
    # Check if test scripts exist
    local required_scripts=(
        "chaos-engineering.sh"
        "failover-validation.sh"
        "partition-rebalancing.sh"
        "rolling-update-tests.sh"
    )
    
    for script in "${required_scripts[@]}"; do
        if [ ! -f "$SCRIPT_DIR/$script" ]; then
            log_error "Required script not found: $SCRIPT_DIR/$script"
            exit 1
        fi
        
        if [ ! -x "$SCRIPT_DIR/$script" ]; then
            log_error "Script not executable: $SCRIPT_DIR/$script"
            exit 1
        fi
    done
    
    log_success "Prerequisites check passed"
}

# Check cluster health before tests
check_cluster_health() {
    log_info "Checking cluster health before starting tests..."
    
    # Check if all pods are ready
    local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.conditions[?(@.type=="Ready")].status=="True")].metadata.name}' | wc -w)
    local total_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].metadata.name}' | wc -w)
    
    if [ "$ready_pods" -ne "$total_pods" ] || [ "$total_pods" -eq 0 ]; then
        log_error "Cluster not healthy: $ready_pods/$total_pods pods ready"
        return 1
    fi
    
    # Basic connectivity test
    local test_pod=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$test_pod" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    # Test basic Redpanda functionality
    if kubectl exec -n "$NAMESPACE" "$test_pod" -- rpk cluster info --brokers localhost:9092 &> /dev/null; then
        log_success "Cluster health check passed - all $total_pods pods ready and responsive"
        return 0
    else
        log_error "Cluster health check failed - pods not responsive"
        return 1
    fi
}

# Run chaos engineering tests
run_chaos_tests() {
    log_info "=== Running Chaos Engineering Tests ==="
    
    local start_time=$(date +%s)
    
    if "$SCRIPT_DIR/chaos-engineering.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" all-scenarios; then
        log_success "Chaos engineering tests completed successfully"
        local success=true
    else
        log_error "Chaos engineering tests failed"
        local success=false
    fi
    
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    log_info "Chaos engineering tests duration: ${duration}s"
    
    return $([ "$success" = true ] && echo 0 || echo 1)
}

# Run failover validation tests
run_failover_tests() {
    log_info "=== Running Failover Validation Tests ==="
    
    local start_time=$(date +%s)
    
    if "$SCRIPT_DIR/failover-validation.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" all-tests; then
        log_success "Failover validation tests completed successfully"
        local success=true
    else
        log_error "Failover validation tests failed"
        local success=false
    fi
    
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    log_info "Failover validation tests duration: ${duration}s"
    
    return $([ "$success" = true ] && echo 0 || echo 1)
}

# Run partition rebalancing tests
run_rebalancing_tests() {
    log_info "=== Running Partition Rebalancing Tests ==="
    
    local start_time=$(date +%s)
    
    if "$SCRIPT_DIR/partition-rebalancing.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" all-tests; then
        log_success "Partition rebalancing tests completed successfully"
        local success=true
    else
        log_error "Partition rebalancing tests failed"
        local success=false
    fi
    
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    log_info "Partition rebalancing tests duration: ${duration}s"
    
    return $([ "$success" = true ] && echo 0 || echo 1)
}

# Run rolling update tests
run_rolling_update_tests() {
    log_info "=== Running Rolling Update Tests ==="
    
    local start_time=$(date +%s)
    
    if "$SCRIPT_DIR/rolling-update-tests.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" all-tests; then
        log_success "Rolling update tests completed successfully"
        local success=true
    else
        log_error "Rolling update tests failed"
        local success=false
    fi
    
    local end_time=$(date +%s)
    local duration=$((end_time - start_time))
    log_info "Rolling update tests duration: ${duration}s"
    
    return $([ "$success" = true ] && echo 0 || echo 1)
}

# Run comprehensive tests
run_comprehensive_tests() {
    log_info "=== Running Comprehensive HA and Failover Tests ==="
    
    local test_suites=("chaos-tests" "failover-tests" "rebalancing-tests" "rolling-update-tests")
    local failed_suites=()
    local start_time=$(date +%s)
    
    for suite in "${test_suites[@]}"; do
        log_info "Starting test suite: $suite"
        
        # Check cluster health before each suite
        if ! check_cluster_health; then
            log_error "Cluster health check failed before $suite"
            failed_suites+=("$suite")
            continue
        fi
        
        case $suite in
            "chaos-tests")
                if ! run_chaos_tests; then
                    failed_suites+=("$suite")
                fi
                ;;
            "failover-tests")
                if ! run_failover_tests; then
                    failed_suites+=("$suite")
                fi
                ;;
            "rebalancing-tests")
                if ! run_rebalancing_tests; then
                    failed_suites+=("$suite")
                fi
                ;;
            "rolling-update-tests")
                if ! run_rolling_update_tests; then
                    failed_suites+=("$suite")
                fi
                ;;
        esac
        
        # Wait between test suites for cluster to stabilize
        if [ "$suite" != "${test_suites[-1]}" ]; then
            log_info "Waiting 120s for cluster stabilization before next test suite..."
            sleep 120
        fi
    done
    
    local end_time=$(date +%s)
    local total_time=$((end_time - start_time))
    
    # Final comprehensive report
    log_info "=== Comprehensive HA and Failover Test Summary ==="
    log_info "Total execution time: ${total_time}s"
    log_info "Total test suites: ${#test_suites[@]}"
    log_info "Failed test suites: ${#failed_suites[@]}"
    
    if [ ${#failed_suites[@]} -eq 0 ]; then
        log_success "All comprehensive HA and failover tests completed successfully"
        log_info "Report saved to: $REPORT_FILE"
        return 0
    else
        log_error "Failed test suites: ${failed_suites[*]}"
        log_info "Report saved to: $REPORT_FILE"
        return 1
    fi
}

# Run quick tests (subset of critical tests)
run_quick_tests() {
    log_info "=== Running Quick HA and Failover Tests ==="
    
    local start_time=$(date +%s)
    local failed_tests=()
    
    # Run critical subset of tests
    log_info "Running single broker failure test..."
    if ! "$SCRIPT_DIR/chaos-engineering.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" single-broker-failure; then
        failed_tests+=("single-broker-failure")
    fi
    
    sleep 60  # Brief recovery time
    
    log_info "Running leader failover test..."
    if ! "$SCRIPT_DIR/failover-validation.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" leader-failover; then
        failed_tests+=("leader-failover")
    fi
    
    sleep 60  # Brief recovery time
    
    log_info "Running node failure rebalancing test..."
    if ! "$SCRIPT_DIR/partition-rebalancing.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" node-failure-rebalance; then
        failed_tests+=("node-failure-rebalance")
    fi
    
    sleep 60  # Brief recovery time
    
    log_info "Running configuration rolling update test..."
    if ! "$SCRIPT_DIR/rolling-update-tests.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" config-update; then
        failed_tests+=("config-update")
    fi
    
    local end_time=$(date +%s)
    local total_time=$((end_time - start_time))
    
    # Quick test summary
    log_info "=== Quick HA and Failover Test Summary ==="
    log_info "Total execution time: ${total_time}s"
    log_info "Total tests: 4"
    log_info "Failed tests: ${#failed_tests[@]}"
    
    if [ ${#failed_tests[@]} -eq 0 ]; then
        log_success "All quick HA and failover tests completed successfully"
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
    echo "HA and Failover Testing Master Report - $(date)" > "$REPORT_FILE"
    echo "Namespace: $NAMESPACE" >> "$REPORT_FILE"
    echo "Release: $RELEASE_NAME" >> "$REPORT_FILE"
    echo "Script Directory: $SCRIPT_DIR" >> "$REPORT_FILE"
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
            -h|--help)
                usage
                exit 0
                ;;
            chaos-tests|failover-tests|rebalancing-tests|rolling-update-tests|comprehensive-tests|quick-tests)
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
    
    # Check initial cluster health
    if ! check_cluster_health; then
        log_error "Initial cluster health check failed"
        exit 1
    fi
    
    # Execute the specified command
    case $COMMAND in
        chaos-tests)
            run_chaos_tests
            ;;
        failover-tests)
            run_failover_tests
            ;;
        rebalancing-tests)
            run_rebalancing_tests
            ;;
        rolling-update-tests)
            run_rolling_update_tests
            ;;
        comprehensive-tests)
            run_comprehensive_tests
            ;;
        quick-tests)
            run_quick_tests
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