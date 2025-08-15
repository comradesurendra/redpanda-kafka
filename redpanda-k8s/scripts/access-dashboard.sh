#!/bin/bash

# Redpanda Dashboard Access Script
# This script helps access the Redpanda Console web dashboard

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
PORT="${PORT:-8080}"
LOCAL_PORT="${LOCAL_PORT:-8080}"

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

# Check if dashboard is enabled
check_dashboard_enabled() {
    log_info "Checking if dashboard is enabled..."
    
    local dashboard_enabled
    dashboard_enabled=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" -o json 2>/dev/null | jq -r '.dashboard.enabled // false' || echo "false")
    
    if [ "$dashboard_enabled" != "true" ]; then
        log_error "Dashboard is not enabled in the Helm release"
        log_error "Enable it by setting dashboard.enabled=true in your values file"
        exit 1
    fi
    
    log_success "Dashboard is enabled"
}

# Check dashboard pod status
check_dashboard_status() {
    log_info "Checking dashboard pod status..."
    
    local dashboard_pods
    dashboard_pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/component=dashboard -o json 2>/dev/null || echo '{"items":[]}')
    
    local pod_count
    pod_count=$(echo "$dashboard_pods" | jq '.items | length')
    
    if [ "$pod_count" -eq 0 ]; then
        log_error "No dashboard pods found"
        log_error "Check if the dashboard deployment exists:"
        log_error "  kubectl get deployment -n $NAMESPACE ${RELEASE_NAME}-dashboard"
        exit 1
    fi
    
    local ready_pods
    ready_pods=$(echo "$dashboard_pods" | jq '[.items[] | select(.status.conditions[]? | select(.type=="Ready" and .status=="True"))] | length')
    
    if [ "$ready_pods" -eq 0 ]; then
        log_error "Dashboard pods are not ready"
        log_error "Check pod status:"
        log_error "  kubectl get pods -n $NAMESPACE -l app.kubernetes.io/component=dashboard"
        log_error "  kubectl describe pods -n $NAMESPACE -l app.kubernetes.io/component=dashboard"
        exit 1
    fi
    
    log_success "$ready_pods out of $pod_count dashboard pods are ready"
}

# Get dashboard service information
get_service_info() {
    log_info "Getting dashboard service information..."
    
    local service_name="${RELEASE_NAME}-dashboard"
    local service_info
    service_info=$(kubectl get service -n "$NAMESPACE" "$service_name" -o json 2>/dev/null || echo '{}')
    
    if [ "$(echo "$service_info" | jq -r '.metadata.name // empty')" = "" ]; then
        log_error "Dashboard service not found: $service_name"
        exit 1
    fi
    
    local service_type
    service_type=$(echo "$service_info" | jq -r '.spec.type')
    
    local service_port
    service_port=$(echo "$service_info" | jq -r '.spec.ports[0].port')
    
    log_info "Service: $service_name"
    log_info "Type: $service_type"
    log_info "Port: $service_port"
    
    case "$service_type" in
        "ClusterIP")
            access_via_port_forward "$service_name" "$service_port"
            ;;
        "NodePort")
            access_via_nodeport "$service_info"
            ;;
        "LoadBalancer")
            access_via_loadbalancer "$service_info"
            ;;
        *)
            log_warning "Unknown service type: $service_type"
            access_via_port_forward "$service_name" "$service_port"
            ;;
    esac
}

# Access via port-forward
access_via_port_forward() {
    local service_name="$1"
    local service_port="$2"
    
    log_info "Setting up port-forward to access dashboard..."
    log_info "Dashboard will be available at: http://localhost:$LOCAL_PORT"
    log_info "Press Ctrl+C to stop port-forwarding"
    echo
    
    # Check if port is already in use
    if lsof -Pi :$LOCAL_PORT -sTCP:LISTEN -t >/dev/null 2>&1; then
        log_warning "Port $LOCAL_PORT is already in use"
        log_info "Trying to find an available port..."
        
        for port in $(seq $((LOCAL_PORT + 1)) $((LOCAL_PORT + 100))); do
            if ! lsof -Pi :$port -sTCP:LISTEN -t >/dev/null 2>&1; then
                LOCAL_PORT=$port
                break
            fi
        done
        
        log_info "Using port $LOCAL_PORT instead"
        log_info "Dashboard will be available at: http://localhost:$LOCAL_PORT"
    fi
    
    # Start port-forward
    kubectl port-forward -n "$NAMESPACE" "service/$service_name" "$LOCAL_PORT:$service_port"
}

# Access via NodePort
access_via_nodeport() {
    local service_info="$1"
    
    local node_port
    node_port=$(echo "$service_info" | jq -r '.spec.ports[0].nodePort')
    
    log_info "Dashboard is accessible via NodePort"
    log_info "Getting node IPs..."
    
    local node_ips
    node_ips=$(kubectl get nodes -o json | jq -r '.items[] | .status.addresses[] | select(.type=="ExternalIP" or .type=="InternalIP") | .address' | head -5)
    
    if [ -z "$node_ips" ]; then
        log_warning "No node IPs found, trying localhost"
        log_info "Dashboard URL: http://localhost:$node_port"
    else
        log_info "Dashboard URLs:"
        while IFS= read -r ip; do
            log_info "  http://$ip:$node_port"
        done <<< "$node_ips"
    fi
}

# Access via LoadBalancer
access_via_loadbalancer() {
    local service_info="$1"
    
    local external_ip
    external_ip=$(echo "$service_info" | jq -r '.status.loadBalancer.ingress[0].ip // .status.loadBalancer.ingress[0].hostname // empty')
    
    local service_port
    service_port=$(echo "$service_info" | jq -r '.spec.ports[0].port')
    
    if [ -n "$external_ip" ]; then
        log_success "Dashboard is accessible via LoadBalancer"
        log_info "Dashboard URL: http://$external_ip:$service_port"
    else
        log_warning "LoadBalancer external IP not yet assigned"
        log_info "Waiting for external IP assignment..."
        
        local timeout=60
        local counter=0
        
        while [ $counter -lt $timeout ]; do
            external_ip=$(kubectl get service -n "$NAMESPACE" "${RELEASE_NAME}-dashboard" -o json | jq -r '.status.loadBalancer.ingress[0].ip // .status.loadBalancer.ingress[0].hostname // empty')
            
            if [ -n "$external_ip" ]; then
                log_success "External IP assigned: $external_ip"
                log_info "Dashboard URL: http://$external_ip:$service_port"
                return 0
            fi
            
            sleep 5
            counter=$((counter + 5))
            log_info "Still waiting for external IP... ($counter/$timeout seconds)"
        done
        
        log_warning "External IP not assigned within timeout"
        log_info "Falling back to port-forward..."
        access_via_port_forward "${RELEASE_NAME}-dashboard" "$service_port"
    fi
}

# Check ingress configuration
check_ingress() {
    log_info "Checking ingress configuration..."
    
    local ingress_name="${RELEASE_NAME}-dashboard"
    local ingress_info
    ingress_info=$(kubectl get ingress -n "$NAMESPACE" "$ingress_name" -o json 2>/dev/null || echo '{}')
    
    if [ "$(echo "$ingress_info" | jq -r '.metadata.name // empty')" != "" ]; then
        log_info "Ingress found: $ingress_name"
        
        local hosts
        hosts=$(echo "$ingress_info" | jq -r '.spec.rules[]?.host // empty' | tr '\n' ' ')
        
        if [ -n "$hosts" ]; then
            log_info "Dashboard is also accessible via ingress:"
            for host in $hosts; do
                local tls_enabled
                tls_enabled=$(echo "$ingress_info" | jq -r --arg host "$host" '.spec.tls[]? | select(.hosts[]? == $host) | .secretName // empty')
                
                if [ -n "$tls_enabled" ]; then
                    log_info "  https://$host"
                else
                    log_info "  http://$host"
                fi
            done
        fi
    else
        log_info "No ingress configured"
    fi
}

# Show dashboard information
show_dashboard_info() {
    log_info "Redpanda Console Dashboard Information:"
    echo
    log_info "The dashboard provides a web interface for:"
    log_info "  • Viewing cluster status and broker information"
    log_info "  • Managing topics and partitions"
    log_info "  • Monitoring consumer groups and lag"
    log_info "  • Browsing messages in topics"
    log_info "  • Viewing cluster configuration"
    log_info "  • Performance metrics and monitoring"
    echo
    
    # Show authentication info if enabled
    local auth_enabled
    auth_enabled=$(helm get values "$RELEASE_NAME" -n "$NAMESPACE" -o json 2>/dev/null | jq -r '.auth.enabled // false' || echo "false")
    
    if [ "$auth_enabled" = "true" ]; then
        log_warning "Authentication is enabled for the Redpanda cluster"
        log_info "The dashboard will connect using the configured SASL credentials"
    else
        log_info "No authentication is configured"
    fi
}

# Main function
main() {
    log_info "Redpanda Dashboard Access Tool"
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release: $RELEASE_NAME"
    log_info "  Local Port: $LOCAL_PORT"
    echo
    
    check_dashboard_enabled
    check_dashboard_status
    check_ingress
    show_dashboard_info
    get_service_info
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
        -p|--port)
            LOCAL_PORT="$2"
            shift 2
            ;;
        --info-only)
            INFO_ONLY="true"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo "Options:"
            echo "  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE        Helm release name (default: redpanda)"
            echo "  -p, --port PORT              Local port for port-forward (default: 8080)"
            echo "      --info-only              Show information only, don't start port-forward"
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
if [ "${INFO_ONLY:-false}" = "true" ]; then
    check_dashboard_enabled
    check_dashboard_status
    check_ingress
    show_dashboard_info
else
    main
fi