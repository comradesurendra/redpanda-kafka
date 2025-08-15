#!/bin/bash

# End-to-End Deployment Validation Script
# This script performs comprehensive validation of Redpanda deployment

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
TIMEOUT="${TIMEOUT:-300}"
KAFKA_VERSION="${KAFKA_VERSION:-4.0}"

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

# Test results tracking
TESTS_PASSED=0
TESTS_FAILED=0
FAILED_TESTS=()

# Function to run a test and track results
run_test() {
    local test_name="$1"
    local test_command="$2"
    
    log_info "Running test: $test_name"
    
    if eval "$test_command"; then
        log_success "✓ $test_name"
        ((TESTS_PASSED++))
        return 0
    else
        log_error "✗ $test_name"
        FAILED_TESTS+=("$test_name")
        ((TESTS_FAILED++))
        return 1
    fi
}

# Validate Helm deployment
validate_helm_deployment() {
    log_info "Validating Helm deployment..."
    
    # Check if release exists
    if ! helm list -n "$NAMESPACE" | grep -q "$RELEASE_NAME"; then
        log_error "Helm release $RELEASE_NAME not found in namespace $NAMESPACE"
        return 1
    fi
    
    # Check release status
    local status
    status=$(helm status "$RELEASE_NAME" -n "$NAMESPACE" -o json | jq -r '.info.status')
    
    if [ "$status" != "deployed" ]; then
        log_error "Helm release status is $status, expected 'deployed'"
        return 1
    fi
    
    log_success "Helm deployment validation passed"
    return 0
}

# Validate pod status
validate_pod_status() {
    log_info "Validating pod status..."
    
    # Wait for pods to be ready
    local ready_pods
    local expected_pods
    
    expected_pods=$(kubectl get statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].spec.replicas}')
    
    log_info "Waiting for $expected_pods pods to be ready..."
    
    local timeout_counter=0
    while [ $timeout_counter -lt $TIMEOUT ]; do
        ready_pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda --field-selector=status.phase=Running -o json | jq '.items | length')
        
        if [ "$ready_pods" -eq "$expected_pods" ]; then
            break
        fi
        
        sleep 5
        ((timeout_counter += 5))
    done
    
    if [ "$ready_pods" -ne "$expected_pods" ]; then
        log_error "Only $ready_pods out of $expected_pods pods are ready"
        kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda
        return 1
    fi
    
    # Check pod readiness
    local unready_pods
    unready_pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json | jq -r '.items[] | select(.status.conditions[] | select(.type=="Ready" and .status=="False")) | .metadata.name')
    
    if [ -n "$unready_pods" ]; then
        log_error "Some pods are not ready: $unready_pods"
        return 1
    fi
    
    log_success "All pods are running and ready"
    return 0
}

# Validate services
validate_services() {
    log_info "Validating services..."
    
    # Check ClusterIP service
    if ! kubectl get service -n "$NAMESPACE" "$RELEASE_NAME" &> /dev/null; then
        log_error "ClusterIP service $RELEASE_NAME not found"
        return 1
    fi
    
    # Check headless service
    if ! kubectl get service -n "$NAMESPACE" "$RELEASE_NAME-headless" &> /dev/null; then
        log_error "Headless service $RELEASE_NAME-headless not found"
        return 1
    fi
    
    # Validate service endpoints
    local endpoints
    endpoints=$(kubectl get endpoints -n "$NAMESPACE" "$RELEASE_NAME" -o json | jq '.subsets[0].addresses | length')
    
    if [ "$endpoints" -eq 0 ]; then
        log_error "No endpoints found for service $RELEASE_NAME"
        return 1
    fi
    
    log_success "Services validation passed"
    return 0
}

# Validate persistent volumes
validate_persistent_volumes() {
    log_info "Validating persistent volumes..."
    
    # Check PVCs
    local pvcs
    pvcs=$(kubectl get pvc -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json | jq '.items | length')
    
    if [ "$pvcs" -eq 0 ]; then
        log_error "No PVCs found for Redpanda"
        return 1
    fi
    
    # Check PVC status
    local unbound_pvcs
    unbound_pvcs=$(kubectl get pvc -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json | jq -r '.items[] | select(.status.phase != "Bound") | .metadata.name')
    
    if [ -n "$unbound_pvcs" ]; then
        log_error "Some PVCs are not bound: $unbound_pvcs"
        return 1
    fi
    
    log_success "Persistent volumes validation passed"
    return 0
}

# Validate Redpanda cluster health
validate_cluster_health() {
    log_info "Validating Redpanda cluster health..."
    
    # Get a pod to run rpk commands
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    # Check cluster status
    local cluster_status
    cluster_status=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster info --brokers localhost:9092 2>/dev/null || echo "failed")
    
    if [ "$cluster_status" = "failed" ]; then
        log_error "Failed to get cluster status"
        return 1
    fi
    
    # Check broker count
    local broker_count
    broker_count=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster info --brokers localhost:9092 2>/dev/null | grep -c "BROKER" || echo "0")
    
    local expected_brokers
    expected_brokers=$(kubectl get statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].spec.replicas}')
    
    if [ "$broker_count" -ne "$expected_brokers" ]; then
        log_error "Expected $expected_brokers brokers, found $broker_count"
        return 1
    fi
    
    log_success "Cluster health validation passed"
    return 0
}

# Validate Kafka API compatibility
validate_kafka_compatibility() {
    log_info "Validating Kafka API compatibility..."
    
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    # Create a test topic
    local test_topic="e2e-validation-topic"
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$test_topic" --brokers localhost:9092 --partitions 3 --replicas 3 2>/dev/null || {
        log_error "Failed to create test topic"
        return 1
    }
    
    # Test producer
    echo "test-message-$(date +%s)" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$test_topic" --brokers localhost:9092 2>/dev/null || {
        log_error "Failed to produce message"
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$test_topic" --brokers localhost:9092 2>/dev/null || true
        return 1
    }
    
    # Test consumer
    local consumed_message
    consumed_message=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 10s rpk topic consume "$test_topic" --brokers localhost:9092 --num 1 2>/dev/null | head -1 || echo "")
    
    if [ -z "$consumed_message" ]; then
        log_error "Failed to consume message"
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$test_topic" --brokers localhost:9092 2>/dev/null || true
        return 1
    fi
    
    # Clean up test topic
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$test_topic" --brokers localhost:9092 2>/dev/null || true
    
    log_success "Kafka API compatibility validation passed"
    return 0
}

# Validate monitoring setup
validate_monitoring() {
    log_info "Validating monitoring setup..."
    
    # Check ServiceMonitor
    if kubectl get servicemonitor -n "$NAMESPACE" "$RELEASE_NAME" &> /dev/null; then
        log_success "ServiceMonitor found"
    else
        log_warning "ServiceMonitor not found (monitoring may be disabled)"
    fi
    
    # Check PrometheusRule
    if kubectl get prometheusrule -n "$NAMESPACE" "$RELEASE_NAME" &> /dev/null; then
        log_success "PrometheusRule found"
    else
        log_warning "PrometheusRule not found (alerting may be disabled)"
    fi
    
    # Test metrics endpoint
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    local metrics_response
    metrics_response=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- curl -s http://localhost:9644/metrics | head -1 || echo "")
    
    if [[ "$metrics_response" == *"# HELP"* ]]; then
        log_success "Metrics endpoint is accessible"
    else
        log_warning "Metrics endpoint may not be working properly"
    fi
    
    return 0
}

# Validate dashboard setup
validate_dashboard() {
    log_info "Validating dashboard setup..."
    
    # Check if dashboard is enabled
    local dashboard_enabled
    dashboard_enabled=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" -o json | jq -r '.dashboard.enabled // false')
    
    if [ "$dashboard_enabled" != "true" ]; then
        log_info "Dashboard is disabled, skipping validation"
        return 0
    fi
    
    # Check dashboard deployment
    if ! kubectl get deployment -n "$NAMESPACE" "$RELEASE_NAME-dashboard" &> /dev/null; then
        log_error "Dashboard deployment not found"
        return 1
    fi
    
    # Check dashboard pods
    local dashboard_pods
    dashboard_pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/component=dashboard -o json | jq '.items | length')
    
    if [ "$dashboard_pods" -eq 0 ]; then
        log_error "No dashboard pods found"
        return 1
    fi
    
    # Check dashboard pod readiness
    local ready_dashboard_pods
    ready_dashboard_pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/component=dashboard -o json | jq '[.items[] | select(.status.conditions[]? | select(.type=="Ready" and .status=="True"))] | length')
    
    if [ "$ready_dashboard_pods" -eq 0 ]; then
        log_error "Dashboard pods are not ready"
        return 1
    fi
    
    # Check dashboard service
    if ! kubectl get service -n "$NAMESPACE" "$RELEASE_NAME-dashboard" &> /dev/null; then
        log_error "Dashboard service not found"
        return 1
    fi
    
    # Test dashboard health endpoint
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/component=dashboard -o jsonpath='{.items[0].metadata.name}')
    
    local health_response
    health_response=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- curl -s http://localhost:8080/health 2>/dev/null || echo "failed")
    
    if [ "$health_response" = "failed" ]; then
        log_warning "Dashboard health endpoint not accessible"
    else
        log_success "Dashboard health endpoint is accessible"
    fi
    
    log_success "Dashboard validation passed"
    return 0
}

# Validate security configuration
validate_security() {
    log_info "Validating security configuration..."
    
    # Check if authentication is enabled
    local auth_enabled
    auth_enabled=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" -o json | jq -r '.auth.enabled // false')
    
    if [ "$auth_enabled" = "true" ]; then
        log_info "Authentication is enabled"
        
        # Check if secrets exist
        if kubectl get secret -n "$NAMESPACE" "$RELEASE_NAME-auth" &> /dev/null; then
            log_success "Authentication secret found"
        else
            log_error "Authentication secret not found"
            return 1
        fi
    else
        log_info "Authentication is disabled"
    fi
    
    # Check if TLS is enabled
    local tls_enabled
    tls_enabled=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" -o json | jq -r '.tls.enabled // false')
    
    if [ "$tls_enabled" = "true" ]; then
        log_info "TLS is enabled"
        
        # Check if TLS secrets exist
        if kubectl get secret -n "$NAMESPACE" "$RELEASE_NAME-tls" &> /dev/null; then
            log_success "TLS secret found"
        else
            log_error "TLS secret not found"
            return 1
        fi
    else
        log_info "TLS is disabled"
    fi
    
    return 0
}

# Main validation function
main() {
    log_info "Starting end-to-end deployment validation..."
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Timeout: $TIMEOUT seconds"
    echo
    
    # Run all validation tests
    run_test "Helm Deployment" "validate_helm_deployment"
    run_test "Pod Status" "validate_pod_status"
    run_test "Services" "validate_services"
    run_test "Persistent Volumes" "validate_persistent_volumes"
    run_test "Cluster Health" "validate_cluster_health"
    run_test "Kafka API Compatibility" "validate_kafka_compatibility"
    run_test "Monitoring Setup" "validate_monitoring"
    run_test "Dashboard Setup" "validate_dashboard"
    run_test "Security Configuration" "validate_security"
    
    # Print summary
    echo
    log_info "Validation Summary:"
    log_success "Tests Passed: $TESTS_PASSED"
    
    if [ $TESTS_FAILED -gt 0 ]; then
        log_error "Tests Failed: $TESTS_FAILED"
        log_error "Failed tests:"
        for test in "${FAILED_TESTS[@]}"; do
            log_error "  - $test"
        done
        echo
        log_error "End-to-end validation failed!"
        exit 1
    else
        echo
        log_success "All validation tests passed!"
        log_success "Redpanda deployment is healthy and ready for use"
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
        -t|--timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo "  -t, --timeout TIMEOUT        Validation timeout in seconds (default: 300)"
            echo "  -h, --help                   Show this help message"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Run main function
main