#!/bin/bash

# Redpanda Post-Deployment Health Verification Script
# This script verifies that Redpanda is healthy and functioning correctly after deployment

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
TIMEOUT="${TIMEOUT:-300}"
CHECK_INTERVAL="${CHECK_INTERVAL:-10}"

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

# Wait for pods to be ready
wait_for_pods() {
    log_info "Waiting for Redpanda pods to be ready..."
    
    local start_time
    start_time=$(date +%s)
    
    while true; do
        local current_time
        current_time=$(date +%s)
        local elapsed=$((current_time - start_time))
        
        if [ $elapsed -gt $TIMEOUT ]; then
            log_error "Timeout waiting for pods to be ready"
            return 1
        fi
        
        local pods_json
        pods_json=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json)
        
        local total_pods ready_pods
        total_pods=$(echo "$pods_json" | jq '.items | length')
        ready_pods=$(echo "$pods_json" | jq '[.items[] | select(.status.conditions[]? | select(.type=="Ready" and .status=="True"))] | length')
        
        log_info "Pods ready: $ready_pods/$total_pods"
        
        if [ "$ready_pods" -eq "$total_pods" ] && [ "$total_pods" -gt 0 ]; then
            log_success "All Redpanda pods are ready"
            return 0
        fi
        
        # Show pod status details
        while IFS= read -r pod; do
            local pod_name phase ready
            pod_name=$(echo "$pod" | jq -r '.metadata.name')
            phase=$(echo "$pod" | jq -r '.status.phase')
            ready=$(echo "$pod" | jq -r '.status.conditions[]? | select(.type=="Ready") | .status // "Unknown"')
            
            log_info "  Pod: $pod_name, Phase: $phase, Ready: $ready"
        done < <(echo "$pods_json" | jq -c '.items[]')
        
        sleep $CHECK_INTERVAL
    done
}

# Check pod health and readiness
check_pod_health() {
    log_info "Checking pod health status..."
    
    local pods_json
    pods_json=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json)
    
    local health_passed=true
    
    while IFS= read -r pod; do
        local pod_name phase ready restart_count
        pod_name=$(echo "$pod" | jq -r '.metadata.name')
        phase=$(echo "$pod" | jq -r '.status.phase')
        ready=$(echo "$pod" | jq -r '.status.conditions[]? | select(.type=="Ready") | .status // "Unknown"')
        restart_count=$(echo "$pod" | jq -r '.status.containerStatuses[]? | .restartCount // 0' | awk '{sum += $1} END {print sum+0}')
        
        log_info "Pod: $pod_name"
        log_info "  Phase: $phase"
        log_info "  Ready: $ready"
        log_info "  Restart Count: $restart_count"
        
        if [ "$phase" != "Running" ]; then
            log_error "  Pod is not in Running phase"
            health_passed=false
        fi
        
        if [ "$ready" != "True" ]; then
            log_error "  Pod is not ready"
            health_passed=false
        fi
        
        if [ "$restart_count" -gt 0 ]; then
            log_warning "  Pod has restarted $restart_count times"
        fi
        
        # Check container status
        local containers
        containers=$(echo "$pod" | jq -c '.status.containerStatuses[]?')
        while IFS= read -r container; do
            local container_name container_ready container_state
            container_name=$(echo "$container" | jq -r '.name')
            container_ready=$(echo "$container" | jq -r '.ready')
            container_state=$(echo "$container" | jq -r '.state | keys[0]')
            
            log_info "  Container: $container_name, Ready: $container_ready, State: $container_state"
            
            if [ "$container_ready" != "true" ]; then
                log_error "    Container is not ready"
                health_passed=false
            fi
        done < <(echo "$containers")
        
        echo
    done < <(echo "$pods_json" | jq -c '.items[]')
    
    if [ "$health_passed" = true ]; then
        log_success "All pods are healthy"
        return 0
    else
        log_error "Some pods are not healthy"
        return 1
    fi
}

# Check services
check_services() {
    log_info "Checking Redpanda services..."
    
    local services_json
    services_json=$(kubectl get services -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json)
    
    local service_count
    service_count=$(echo "$services_json" | jq '.items | length')
    
    if [ "$service_count" -eq 0 ]; then
        log_error "No Redpanda services found"
        return 1
    fi
    
    while IFS= read -r service; do
        local service_name service_type cluster_ip ports
        service_name=$(echo "$service" | jq -r '.metadata.name')
        service_type=$(echo "$service" | jq -r '.spec.type')
        cluster_ip=$(echo "$service" | jq -r '.spec.clusterIP // "None"')
        ports=$(echo "$service" | jq -r '.spec.ports[]? | "\(.name):\(.port)/\(.protocol)"' | tr '\n' ' ')
        
        log_info "Service: $service_name"
        log_info "  Type: $service_type"
        log_info "  Cluster IP: $cluster_ip"
        log_info "  Ports: $ports"
        echo
    done < <(echo "$services_json" | jq -c '.items[]')
    
    log_success "Services are configured correctly"
    return 0
}

# Check persistent volumes
check_persistent_volumes() {
    log_info "Checking persistent volumes..."
    
    local pvcs_json
    pvcs_json=$(kubectl get pvc -n "$NAMESPACE" -o json)
    
    local pvc_count
    pvc_count=$(echo "$pvcs_json" | jq '.items | length')
    
    if [ "$pvc_count" -eq 0 ]; then
        log_warning "No persistent volume claims found"
        return 0
    fi
    
    local pvc_health_passed=true
    
    while IFS= read -r pvc; do
        local pvc_name status capacity storage_class
        pvc_name=$(echo "$pvc" | jq -r '.metadata.name')
        status=$(echo "$pvc" | jq -r '.status.phase')
        capacity=$(echo "$pvc" | jq -r '.status.capacity.storage // "Unknown"')
        storage_class=$(echo "$pvc" | jq -r '.spec.storageClassName // "default"')
        
        log_info "PVC: $pvc_name"
        log_info "  Status: $status"
        log_info "  Capacity: $capacity"
        log_info "  Storage Class: $storage_class"
        
        if [ "$status" != "Bound" ]; then
            log_error "  PVC is not bound"
            pvc_health_passed=false
        fi
        echo
    done < <(echo "$pvcs_json" | jq -c '.items[]')
    
    if [ "$pvc_health_passed" = true ]; then
        log_success "All persistent volumes are healthy"
        return 0
    else
        log_error "Some persistent volumes are not healthy"
        return 1
    fi
}

# Test Redpanda connectivity
test_redpanda_connectivity() {
    log_info "Testing Redpanda connectivity..."
    
    # Get the first pod name for testing
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_error "No Redpanda pods found for connectivity testing"
        return 1
    fi
    
    log_info "Using pod: $pod_name"
    
    # Test admin API connectivity
    log_info "Testing admin API connectivity..."
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- curl -s -f http://localhost:9644/v1/status > /dev/null; then
        log_success "Admin API is accessible"
    else
        log_error "Admin API is not accessible"
        return 1
    fi
    
    # Test cluster info
    log_info "Getting cluster information..."
    local cluster_info
    if cluster_info=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster info --brokers localhost:9092 2>/dev/null); then
        log_success "Cluster info retrieved successfully"
        echo "$cluster_info" | while IFS= read -r line; do
            log_info "  $line"
        done
    else
        log_error "Failed to retrieve cluster information"
        return 1
    fi
    
    return 0
}

# Test basic Kafka operations
test_kafka_operations() {
    log_info "Testing basic Kafka operations..."
    
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_error "No Redpanda pods found for Kafka testing"
        return 1
    fi
    
    local test_topic="health-check-topic"
    local test_message="health-check-message-$(date +%s)"
    
    # Create test topic
    log_info "Creating test topic: $test_topic"
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$test_topic" --brokers localhost:9092 > /dev/null 2>&1; then
        log_success "Test topic created successfully"
    else
        log_error "Failed to create test topic"
        return 1
    fi
    
    # Produce test message
    log_info "Producing test message..."
    if echo "$test_message" | kubectl exec -i -n "$NAMESPACE" "$pod_name" -- rpk topic produce "$test_topic" --brokers localhost:9092 > /dev/null 2>&1; then
        log_success "Test message produced successfully"
    else
        log_error "Failed to produce test message"
        return 1
    fi
    
    # Consume test message
    log_info "Consuming test message..."
    local consumed_message
    if consumed_message=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- timeout 10 rpk topic consume "$test_topic" --brokers localhost:9092 --num 1 --offset start 2>/dev/null | grep "$test_message"); then
        log_success "Test message consumed successfully"
        log_info "  Message: $consumed_message"
    else
        log_error "Failed to consume test message"
        return 1
    fi
    
    # Clean up test topic
    log_info "Cleaning up test topic..."
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$test_topic" --brokers localhost:9092 > /dev/null 2>&1; then
        log_success "Test topic deleted successfully"
    else
        log_warning "Failed to delete test topic (this is not critical)"
    fi
    
    return 0
}

# Check monitoring endpoints
check_monitoring() {
    log_info "Checking monitoring endpoints..."
    
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_error "No Redpanda pods found for monitoring check"
        return 1
    fi
    
    # Check metrics endpoint
    log_info "Testing metrics endpoint..."
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- curl -s -f http://localhost:9644/metrics > /dev/null; then
        log_success "Metrics endpoint is accessible"
    else
        log_error "Metrics endpoint is not accessible"
        return 1
    fi
    
    # Check if ServiceMonitor exists (if monitoring is enabled)
    local servicemonitor_count
    servicemonitor_count=$(kubectl get servicemonitor -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o json 2>/dev/null | jq '.items | length' || echo "0")
    
    if [ "$servicemonitor_count" -gt 0 ]; then
        log_success "ServiceMonitor found for Prometheus integration"
    else
        log_info "No ServiceMonitor found (monitoring may not be enabled)"
    fi
    
    return 0
}

# Generate health report
generate_health_report() {
    log_info "Generating health report..."
    
    local report_file="/tmp/redpanda-health-report-$(date +%Y%m%d-%H%M%S).txt"
    
    {
        echo "Redpanda Health Report"
        echo "====================="
        echo "Generated: $(date)"
        echo "Namespace: $NAMESPACE"
        echo "Release: $RELEASE_NAME"
        echo ""
        
        echo "Pod Status:"
        kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide
        echo ""
        
        echo "Service Status:"
        kubectl get services -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide
        echo ""
        
        echo "PVC Status:"
        kubectl get pvc -n "$NAMESPACE" -o wide
        echo ""
        
        echo "Recent Events:"
        kubectl get events -n "$NAMESPACE" --sort-by='.lastTimestamp' | tail -20
        echo ""
        
        echo "Pod Logs (last 50 lines from first pod):"
        local pod_name
        pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
        if [ -n "$pod_name" ]; then
            kubectl logs -n "$NAMESPACE" "$pod_name" --tail=50
        fi
    } > "$report_file"
    
    log_success "Health report generated: $report_file"
    return 0
}

# Main health check function
main() {
    log_info "Starting Redpanda post-deployment health verification..."
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Timeout: ${TIMEOUT}s"
    log_info "  Check Interval: ${CHECK_INTERVAL}s"
    echo
    
    local health_passed=true
    
    # Run health checks
    if ! wait_for_pods; then
        health_passed=false
    fi
    echo
    
    if ! check_pod_health; then
        health_passed=false
    fi
    echo
    
    if ! check_services; then
        health_passed=false
    fi
    echo
    
    if ! check_persistent_volumes; then
        health_passed=false
    fi
    echo
    
    if ! test_redpanda_connectivity; then
        health_passed=false
    fi
    echo
    
    if ! test_kafka_operations; then
        health_passed=false
    fi
    echo
    
    if ! check_monitoring; then
        health_passed=false
    fi
    echo
    
    # Generate health report regardless of status
    generate_health_report
    echo
    
    if [ "$health_passed" = true ]; then
        log_success "All health checks passed!"
        log_success "Redpanda deployment is healthy and ready for use"
        exit 0
    else
        log_error "Some health checks failed!"
        log_error "Please review the issues and check the health report"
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
        -t|--timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        -i|--interval)
            CHECK_INTERVAL="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo "  -t, --timeout TIMEOUT        Timeout in seconds (default: 300)"
            echo "  -i, --interval INTERVAL      Check interval in seconds (default: 10)"
            echo "  -h, --help                   Show this help message"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Check if kubectl is available
if ! command -v kubectl &> /dev/null; then
    log_error "kubectl is not installed or not in PATH"
    exit 1
fi

# Check if jq is available
if ! command -v jq &> /dev/null; then
    log_error "jq is not installed or not in PATH"
    log_error "Please install jq to run this script"
    exit 1
fi

# Run main function
main