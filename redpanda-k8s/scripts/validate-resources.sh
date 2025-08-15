#!/bin/bash

# Redpanda Cluster Resource Validation Script
# This script validates that the Kubernetes cluster has sufficient resources for Redpanda

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
REPLICAS="${REPLICAS:-3}"
CPU_REQUEST="${CPU_REQUEST:-1000m}"
MEMORY_REQUEST="${MEMORY_REQUEST:-2Gi}"
STORAGE_REQUEST="${STORAGE_REQUEST:-100Gi}"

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

# Convert resource units to comparable values
convert_cpu_to_millicores() {
    local cpu="$1"
    if [[ "$cpu" =~ ^[0-9]+m$ ]]; then
        echo "${cpu%m}"
    elif [[ "$cpu" =~ ^[0-9]+$ ]]; then
        echo $((cpu * 1000))
    elif [[ "$cpu" =~ ^[0-9]*\.?[0-9]+$ ]]; then
        echo $(echo "$cpu * 1000" | bc | cut -d. -f1)
    else
        echo "0"
    fi
}

convert_memory_to_bytes() {
    local memory="$1"
    if [[ "$memory" =~ ^[0-9]+Ki$ ]]; then
        echo $((${memory%Ki} * 1024))
    elif [[ "$memory" =~ ^[0-9]+Mi$ ]]; then
        echo $((${memory%Mi} * 1024 * 1024))
    elif [[ "$memory" =~ ^[0-9]+Gi$ ]]; then
        echo $((${memory%Gi} * 1024 * 1024 * 1024))
    elif [[ "$memory" =~ ^[0-9]+Ti$ ]]; then
        echo $((${memory%Ti} * 1024 * 1024 * 1024 * 1024))
    elif [[ "$memory" =~ ^[0-9]+$ ]]; then
        echo "$memory"
    else
        echo "0"
    fi
}

convert_storage_to_bytes() {
    local storage="$1"
    if [[ "$storage" =~ ^[0-9]+Gi$ ]]; then
        echo $((${storage%Gi} * 1024 * 1024 * 1024))
    elif [[ "$storage" =~ ^[0-9]+Ti$ ]]; then
        echo $((${storage%Ti} * 1024 * 1024 * 1024 * 1024))
    elif [[ "$storage" =~ ^[0-9]+Mi$ ]]; then
        echo $((${storage%Mi} * 1024 * 1024))
    elif [[ "$storage" =~ ^[0-9]+$ ]]; then
        echo "$storage"
    else
        echo "0"
    fi
}

# Check node resources
check_node_resources() {
    log_info "Checking node resources..."
    
    # Get node information
    local nodes_json
    nodes_json=$(kubectl get nodes -o json)
    
    if [ "$(echo "$nodes_json" | jq '.items | length')" -eq 0 ]; then
        log_error "No nodes found in the cluster"
        return 1
    fi
    
    local total_allocatable_cpu=0
    local total_allocatable_memory=0
    local node_count=0
    local schedulable_nodes=0
    
    # Process each node
    while IFS= read -r node; do
        local node_name ready_status cpu_allocatable memory_allocatable taints
        node_name=$(echo "$node" | jq -r '.metadata.name')
        ready_status=$(echo "$node" | jq -r '.status.conditions[] | select(.type=="Ready") | .status')
        cpu_allocatable=$(echo "$node" | jq -r '.status.allocatable.cpu // "0"')
        memory_allocatable=$(echo "$node" | jq -r '.status.allocatable.memory // "0"')
        taints=$(echo "$node" | jq -r '.spec.taints // [] | length')
        
        node_count=$((node_count + 1))
        
        log_info "Node: $node_name"
        log_info "  Ready: $ready_status"
        log_info "  Allocatable CPU: $cpu_allocatable"
        log_info "  Allocatable Memory: $memory_allocatable"
        log_info "  Taints: $taints"
        
        if [ "$ready_status" = "True" ] && [ "$taints" -eq 0 ]; then
            schedulable_nodes=$((schedulable_nodes + 1))
            local cpu_millicores memory_bytes
            cpu_millicores=$(convert_cpu_to_millicores "$cpu_allocatable")
            memory_bytes=$(convert_memory_to_bytes "$memory_allocatable")
            
            total_allocatable_cpu=$((total_allocatable_cpu + cpu_millicores))
            total_allocatable_memory=$((total_allocatable_memory + memory_bytes))
        fi
        echo
    done < <(echo "$nodes_json" | jq -c '.items[]')
    
    log_info "Cluster summary:"
    log_info "  Total nodes: $node_count"
    log_info "  Schedulable nodes: $schedulable_nodes"
    log_info "  Total allocatable CPU: ${total_allocatable_cpu}m"
    log_info "  Total allocatable Memory: $((total_allocatable_memory / 1024 / 1024 / 1024))Gi"
    
    # Calculate required resources
    local required_cpu_millicores required_memory_bytes
    required_cpu_millicores=$(convert_cpu_to_millicores "$CPU_REQUEST")
    required_memory_bytes=$(convert_memory_to_bytes "$MEMORY_REQUEST")
    
    local total_required_cpu=$((required_cpu_millicores * REPLICAS))
    local total_required_memory=$((required_memory_bytes * REPLICAS))
    
    log_info "Required resources for $REPLICAS Redpanda replicas:"
    log_info "  CPU: ${total_required_cpu}m"
    log_info "  Memory: $((total_required_memory / 1024 / 1024 / 1024))Gi"
    
    # Validate resources
    local validation_passed=true
    
    if [ "$schedulable_nodes" -lt "$REPLICAS" ]; then
        log_error "Insufficient schedulable nodes. Required: $REPLICAS, Available: $schedulable_nodes"
        validation_passed=false
    fi
    
    if [ "$total_allocatable_cpu" -lt "$total_required_cpu" ]; then
        log_error "Insufficient CPU resources. Required: ${total_required_cpu}m, Available: ${total_allocatable_cpu}m"
        validation_passed=false
    fi
    
    if [ "$total_allocatable_memory" -lt "$total_required_memory" ]; then
        log_error "Insufficient memory resources. Required: $((total_required_memory / 1024 / 1024 / 1024))Gi, Available: $((total_allocatable_memory / 1024 / 1024 / 1024))Gi"
        validation_passed=false
    fi
    
    if [ "$validation_passed" = true ]; then
        log_success "Node resources validation passed"
        return 0
    else
        log_error "Node resources validation failed"
        return 1
    fi
}

# Check storage classes and availability
check_storage_resources() {
    log_info "Checking storage resources..."
    
    # Get storage classes
    local storage_classes_json
    storage_classes_json=$(kubectl get storageclass -o json)
    
    if [ "$(echo "$storage_classes_json" | jq '.items | length')" -eq 0 ]; then
        log_warning "No storage classes found in the cluster"
        log_warning "Persistent volumes may not be provisioned automatically"
        return 1
    fi
    
    log_info "Available storage classes:"
    while IFS= read -r sc; do
        local sc_name provisioner default_annotation
        sc_name=$(echo "$sc" | jq -r '.metadata.name')
        provisioner=$(echo "$sc" | jq -r '.provisioner')
        default_annotation=$(echo "$sc" | jq -r '.metadata.annotations["storageclass.kubernetes.io/is-default-class"] // "false"')
        
        local default_marker=""
        if [ "$default_annotation" = "true" ]; then
            default_marker=" (default)"
        fi
        
        log_info "  - $sc_name (provisioner: $provisioner)$default_marker"
    done < <(echo "$storage_classes_json" | jq -c '.items[]')
    
    # Check for default storage class
    local default_sc
    default_sc=$(echo "$storage_classes_json" | jq -r '.items[] | select(.metadata.annotations["storageclass.kubernetes.io/is-default-class"] == "true") | .metadata.name')
    
    if [ -n "$default_sc" ]; then
        log_success "Default storage class found: $default_sc"
    else
        log_warning "No default storage class found"
        log_warning "You may need to specify a storage class in values.yaml"
    fi
    
    # Calculate total storage requirement
    local required_storage_bytes
    required_storage_bytes=$(convert_storage_to_bytes "$STORAGE_REQUEST")
    local total_required_storage=$((required_storage_bytes * REPLICAS))
    
    log_info "Required storage for $REPLICAS Redpanda replicas:"
    log_info "  Total: $((total_required_storage / 1024 / 1024 / 1024))Gi"
    
    log_success "Storage resources validation completed"
    return 0
}

# Check existing resource usage
check_existing_usage() {
    log_info "Checking existing resource usage..."
    
    # Get pod resource usage
    local pods_json
    pods_json=$(kubectl get pods --all-namespaces -o json)
    
    local total_cpu_requests=0
    local total_memory_requests=0
    
    while IFS= read -r pod; do
        local containers
        containers=$(echo "$pod" | jq -c '.spec.containers[]?')
        
        while IFS= read -r container; do
            local cpu_request memory_request
            cpu_request=$(echo "$container" | jq -r '.resources.requests.cpu // "0"')
            memory_request=$(echo "$container" | jq -r '.resources.requests.memory // "0"')
            
            if [ "$cpu_request" != "0" ]; then
                local cpu_millicores
                cpu_millicores=$(convert_cpu_to_millicores "$cpu_request")
                total_cpu_requests=$((total_cpu_requests + cpu_millicores))
            fi
            
            if [ "$memory_request" != "0" ]; then
                local memory_bytes
                memory_bytes=$(convert_memory_to_bytes "$memory_request")
                total_memory_requests=$((total_memory_requests + memory_bytes))
            fi
        done < <(echo "$containers")
    done < <(echo "$pods_json" | jq -c '.items[]')
    
    log_info "Current cluster resource usage:"
    log_info "  CPU requests: ${total_cpu_requests}m"
    log_info "  Memory requests: $((total_memory_requests / 1024 / 1024 / 1024))Gi"
    
    log_success "Resource usage check completed"
    return 0
}

# Check persistent volumes
check_persistent_volumes() {
    log_info "Checking persistent volumes..."
    
    # Get persistent volumes
    local pvs_json
    pvs_json=$(kubectl get pv -o json)
    
    local total_available_storage=0
    local pv_count=0
    
    if [ "$(echo "$pvs_json" | jq '.items | length')" -gt 0 ]; then
        while IFS= read -r pv; do
            local pv_name status capacity
            pv_name=$(echo "$pv" | jq -r '.metadata.name')
            status=$(echo "$pv" | jq -r '.status.phase')
            capacity=$(echo "$pv" | jq -r '.spec.capacity.storage // "0"')
            
            pv_count=$((pv_count + 1))
            
            if [ "$status" = "Available" ]; then
                local capacity_bytes
                capacity_bytes=$(convert_storage_to_bytes "$capacity")
                total_available_storage=$((total_available_storage + capacity_bytes))
            fi
            
            log_info "  PV: $pv_name, Status: $status, Capacity: $capacity"
        done < <(echo "$pvs_json" | jq -c '.items[]')
        
        log_info "Total available storage from PVs: $((total_available_storage / 1024 / 1024 / 1024))Gi"
    else
        log_info "No persistent volumes found (dynamic provisioning may be used)"
    fi
    
    log_success "Persistent volumes check completed"
    return 0
}

# Main validation function
main() {
    log_info "Starting Redpanda cluster resource validation..."
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Replicas: $REPLICAS"
    log_info "  CPU Request per replica: $CPU_REQUEST"
    log_info "  Memory Request per replica: $MEMORY_REQUEST"
    log_info "  Storage Request per replica: $STORAGE_REQUEST"
    echo
    
    local validation_passed=true
    
    # Run validation checks
    if ! check_node_resources; then
        validation_passed=false
    fi
    echo
    
    if ! check_storage_resources; then
        validation_passed=false
    fi
    echo
    
    check_existing_usage
    echo
    
    check_persistent_volumes
    echo
    
    if [ "$validation_passed" = true ]; then
        log_success "All resource validation checks passed!"
        log_success "The cluster has sufficient resources for Redpanda deployment"
        exit 0
    else
        log_error "Resource validation failed!"
        log_error "Please address the resource constraints before deploying Redpanda"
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
        -r|--replicas)
            REPLICAS="$2"
            shift 2
            ;;
        --cpu-request)
            CPU_REQUEST="$2"
            shift 2
            ;;
        --memory-request)
            MEMORY_REQUEST="$2"
            shift 2
            ;;
        --storage-request)
            STORAGE_REQUEST="$2"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE        Kubernetes namespace (default: redpanda)"
            echo "  -r, --replicas REPLICAS          Number of Redpanda replicas (default: 3)"
            echo "      --cpu-request CPU            CPU request per replica (default: 1000m)"
            echo "      --memory-request MEMORY      Memory request per replica (default: 2Gi)"
            echo "      --storage-request STORAGE    Storage request per replica (default: 100Gi)"
            echo "  -h, --help                       Show this help message"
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

# Check if bc is available (for floating point calculations)
if ! command -v bc &> /dev/null; then
    log_warning "bc is not installed, floating point CPU calculations may not work correctly"
fi

# Run main function
main