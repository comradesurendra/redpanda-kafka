#!/bin/bash

# Kafka 4.x Configuration Validation Script
# This script validates that Redpanda is properly configured for Kafka 4.x compatibility

set -euo pipefail

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
NAMESPACE="${NAMESPACE:-default}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
TIMEOUT="${TIMEOUT:-300}"

echo "🔍 Validating Kafka 4.x compatibility configuration for Redpanda..."
echo "Namespace: $NAMESPACE"
echo "Release: $RELEASE_NAME"
echo ""

# Function to print status
print_status() {
    local status=$1
    local message=$2
    if [ "$status" = "OK" ]; then
        echo -e "${GREEN}✓${NC} $message"
    elif [ "$status" = "WARN" ]; then
        echo -e "${YELLOW}⚠${NC} $message"
    else
        echo -e "${RED}✗${NC} $message"
    fi
}

# Function to check if pods are ready
check_pods_ready() {
    echo "Checking if Redpanda pods are ready..."
    
    local ready_pods
    ready_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda-k8s,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[?(@.status.phase=="Running")].metadata.name}' | wc -w)
    local total_pods
    total_pods=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda-k8s,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[*].metadata.name}' | wc -w)
    
    if [ "$ready_pods" -eq "$total_pods" ] && [ "$total_pods" -gt 0 ]; then
        print_status "OK" "All $total_pods Redpanda pods are ready"
        return 0
    else
        print_status "FAIL" "Only $ready_pods out of $total_pods pods are ready"
        return 1
    fi
}

# Function to validate ConfigMap configuration
validate_configmap() {
    echo "Validating Kafka 4.x configuration in ConfigMap..."
    
    local configmap_name="${RELEASE_NAME}-redpanda-k8s-config"
    
    # Check if ConfigMap exists
    if ! kubectl get configmap "$configmap_name" -n "$NAMESPACE" >/dev/null 2>&1; then
        print_status "FAIL" "ConfigMap $configmap_name not found"
        return 1
    fi
    
    # Extract configuration
    local config
    config=$(kubectl get configmap "$configmap_name" -n "$NAMESPACE" -o jsonpath='{.data.redpanda\.yaml}')
    
    # Check Kafka API version
    if echo "$config" | grep -q "kafka_api_version.*4\.0"; then
        print_status "OK" "Kafka API version 4.0 configured"
    else
        print_status "FAIL" "Kafka API version 4.0 not found in configuration"
    fi
    
    # Check transactions enabled
    if echo "$config" | grep -q "enable_transactions.*true"; then
        print_status "OK" "Transactions enabled"
    else
        print_status "FAIL" "Transactions not enabled"
    fi
    
    # Check idempotence enabled
    if echo "$config" | grep -q "enable_idempotence.*true"; then
        print_status "OK" "Idempotence enabled"
    else
        print_status "FAIL" "Idempotence not enabled"
    fi
    
    # Check transaction coordinator configuration
    if echo "$config" | grep -q "transaction_coordinator_replication"; then
        print_status "OK" "Transaction coordinator replication configured"
    else
        print_status "WARN" "Transaction coordinator replication not explicitly configured"
    fi
    
    if echo "$config" | grep -q "transaction_coordinator_partitions"; then
        print_status "OK" "Transaction coordinator partitions configured"
    else
        print_status "WARN" "Transaction coordinator partitions not explicitly configured"
    fi
    
    # Check seed servers configuration
    local seed_count
    seed_count=$(echo "$config" | grep -c "address.*headless" || true)
    if [ "$seed_count" -ge 3 ]; then
        print_status "OK" "Seed servers properly configured ($seed_count servers)"
    else
        print_status "FAIL" "Insufficient seed servers configured ($seed_count servers)"
    fi
    
    # Check broker discovery configuration
    if echo "$config" | grep -q "brokers:" && echo "$config" | grep -q "headless"; then
        print_status "OK" "Broker discovery configured"
    else
        print_status "FAIL" "Broker discovery not properly configured"
    fi
}

# Function to test Kafka 4.x API connectivity
test_kafka_api() {
    echo "Testing Kafka 4.x API connectivity..."
    
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda-k8s,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        print_status "FAIL" "No Redpanda pods found"
        return 1
    fi
    
    # Test broker list
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster info >/dev/null 2>&1; then
        print_status "OK" "Cluster info accessible via rpk"
    else
        print_status "FAIL" "Cannot access cluster info via rpk"
    fi
    
    # Test topic operations (Kafka 4.x feature)
    local test_topic="kafka4x-test-topic-$(date +%s)"
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic create "$test_topic" --partitions 3 --replicas 3 >/dev/null 2>&1; then
        print_status "OK" "Topic creation successful (Kafka 4.x API)"
        
        # Clean up test topic
        kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic delete "$test_topic" >/dev/null 2>&1 || true
    else
        print_status "FAIL" "Topic creation failed"
    fi
}

# Function to validate transaction support
validate_transactions() {
    echo "Validating transaction support..."
    
    local pod_name
    pod_name=$(kubectl get pods -n "$NAMESPACE" -l "app.kubernetes.io/name=redpanda-k8s,app.kubernetes.io/instance=$RELEASE_NAME" -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        print_status "FAIL" "No Redpanda pods found"
        return 1
    fi
    
    # Check if transaction coordinator is running
    if kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk cluster info | grep -q "transaction"; then
        print_status "OK" "Transaction coordinator detected"
    else
        print_status "WARN" "Transaction coordinator status unclear"
    fi
    
    # Test transaction topic creation (internal topic)
    local tx_topics
    tx_topics=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic list | grep -c "__transaction" || true)
    if [ "$tx_topics" -gt 0 ]; then
        print_status "OK" "Transaction topics found ($tx_topics topics)"
    else
        print_status "WARN" "No transaction topics found (may be created on first use)"
    fi
}

# Main validation function
main() {
    echo "Starting Kafka 4.x compatibility validation..."
    echo "================================================"
    
    local exit_code=0
    
    # Check if kubectl is available
    if ! command -v kubectl >/dev/null 2>&1; then
        print_status "FAIL" "kubectl not found in PATH"
        exit 1
    fi
    
    # Wait for pods to be ready
    echo "Waiting for Redpanda pods to be ready (timeout: ${TIMEOUT}s)..."
    local count=0
    while [ $count -lt $TIMEOUT ]; do
        if check_pods_ready; then
            break
        fi
        sleep 5
        count=$((count + 5))
    done
    
    if [ $count -ge $TIMEOUT ]; then
        print_status "FAIL" "Timeout waiting for pods to be ready"
        exit 1
    fi
    
    echo ""
    
    # Run validation checks
    validate_configmap || exit_code=1
    echo ""
    
    test_kafka_api || exit_code=1
    echo ""
    
    validate_transactions || exit_code=1
    echo ""
    
    # Summary
    echo "================================================"
    if [ $exit_code -eq 0 ]; then
        echo -e "${GREEN}✓ Kafka 4.x compatibility validation completed successfully${NC}"
    else
        echo -e "${RED}✗ Kafka 4.x compatibility validation failed${NC}"
    fi
    
    exit $exit_code
}

# Run main function
main "$@"