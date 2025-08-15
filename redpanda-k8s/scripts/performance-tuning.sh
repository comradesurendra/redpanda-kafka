#!/bin/bash

# Redpanda Performance Tuning Script
# This script provides automated performance tuning and configuration templates

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHART_PATH="${CHART_PATH:-./}"
VALUES_FILE="${VALUES_FILE:-values.yaml}"
WORKLOAD_TYPE="${WORKLOAD_TYPE:-balanced}"
PERFORMANCE_PROFILE="${PERFORMANCE_PROFILE:-production}"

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

# Help function
show_help() {
    cat << EOF
Redpanda Performance Tuning Script

USAGE:
    $0 [OPTIONS] COMMAND

COMMANDS:
    analyze-performance         Analyze current cluster performance
    apply-tuning               Apply performance tuning configuration
    create-template            Create performance tuning template
    benchmark                  Run performance benchmarks
    optimize-resources         Optimize resource allocation
    tune-for-workload          Tune configuration for specific workload
    generate-config            Generate optimized configuration
    validate-tuning            Validate applied tuning settings
    reset-to-defaults          Reset to default configuration
    export-metrics             Export performance metrics

WORKLOAD TYPES:
    high-throughput            Optimize for maximum throughput
    low-latency               Optimize for minimum latency
    balanced                  Balance between throughput and latency
    batch-processing          Optimize for batch workloads
    streaming                 Optimize for real-time streaming
    analytics                 Optimize for analytical workloads

PERFORMANCE PROFILES:
    development               Development/testing profile
    production                Production-ready profile
    high-performance          Maximum performance profile
    resource-constrained      Optimized for limited resources

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE          Helm release name (default: redpanda)
    -c, --chart CHART_PATH         Path to Helm chart (default: ./)
    -f, --values VALUES_FILE       Values file name (default: values.yaml)
    -w, --workload-type TYPE       Workload type (default: balanced)
    -p, --profile PROFILE          Performance profile (default: production)
    --cpu-cores CORES              Number of CPU cores per broker
    --memory-gb GB                 Memory in GB per broker
    --storage-type TYPE            Storage type (ssd/nvme/hdd)
    --network-bandwidth MBPS       Network bandwidth in Mbps
    --apply-immediately            Apply tuning immediately
    --backup-current               Backup current configuration
    --dry-run                      Show what would be done without executing
    -h, --help                     Show this help message

EXAMPLES:
    # Analyze current performance
    $0 analyze-performance

    # Apply high-throughput tuning
    $0 --workload-type high-throughput apply-tuning

    # Create template for low-latency workload
    $0 --workload-type low-latency create-template

    # Run benchmarks
    $0 benchmark

    # Optimize for 8 cores, 16GB RAM, SSD storage
    $0 --cpu-cores 8 --memory-gb 16 --storage-type ssd optimize-resources

    # Generate config for streaming workload
    $0 --workload-type streaming generate-config

EOF
}

# Validate prerequisites
validate_prerequisites() {
    log_info "Validating prerequisites..."
    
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
        log_error "Please install the missing tools and try again"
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
    
    log_success "Prerequisites validated"
}

# Analyze current performance
analyze_performance() {
    log_info "Analyzing current cluster performance..."
    
    local pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || echo "")
    
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local report_file="/tmp/redpanda-performance-analysis-$(date +%Y%m%d-%H%M%S).txt"
    
    echo "Redpanda Performance Analysis Report" > "$report_file"
    echo "====================================" >> "$report_file"
    echo "Analysis Date: $(date)" >> "$report_file"
    echo "Namespace: $NAMESPACE" >> "$report_file"
    echo "Release: $RELEASE_NAME" >> "$report_file"
    echo "" >> "$report_file"
    
    # Analyze resource usage
    echo "Resource Usage Analysis:" >> "$report_file"
    echo "------------------------" >> "$report_file"
    
    for pod in $pods; do
        echo "Pod: $pod" >> "$report_file"
        
        # CPU and Memory usage
        local metrics=$(kubectl top pod -n "$NAMESPACE" "$pod" --no-headers 2>/dev/null || echo "$pod 0m 0Mi")
        echo "  Current Usage: $metrics" >> "$report_file"
        
        # Resource requests and limits
        local resources=$(kubectl get pod -n "$NAMESPACE" "$pod" -o json | jq -r '.spec.containers[0].resources')
        echo "  Resource Requests: $(echo "$resources" | jq -r '.requests // "Not set"')" >> "$report_file"
        echo "  Resource Limits: $(echo "$resources" | jq -r '.limits // "Not set"')" >> "$report_file"
        
        # Storage usage
        local storage_usage=$(kubectl exec -n "$NAMESPACE" "$pod" -- df -h /var/lib/redpanda/data 2>/dev/null | tail -1 || echo "N/A")
        echo "  Storage Usage: $storage_usage" >> "$report_file"
        
        echo "" >> "$report_file"
    done
    
    # Analyze configuration
    echo "Configuration Analysis:" >> "$report_file"
    echo "----------------------" >> "$report_file"
    
    local first_pod=$(echo "$pods" | awk '{print $1}')
    
    # Get current Redpanda configuration
    kubectl exec -n "$NAMESPACE" "$first_pod" -- rpk cluster config list 2>/dev/null | head -20 >> "$report_file" || {
        echo "Failed to retrieve cluster configuration" >> "$report_file"
    }
    
    # Performance recommendations
    echo "" >> "$report_file"
    echo "Performance Recommendations:" >> "$report_file"
    echo "---------------------------" >> "$report_file"
    
    # Check CPU allocation
    local cpu_request=$(kubectl get pod -n "$NAMESPACE" "$first_pod" -o json | jq -r '.spec.containers[0].resources.requests.cpu // "1000m"')
    local cpu_cores=$(echo "$cpu_request" | sed 's/m$//' | awk '{print $1/1000}')
    
    if (( $(echo "$cpu_cores < 2" | bc -l) )); then
        echo "- Consider increasing CPU allocation (current: ${cpu_cores} cores)" >> "$report_file"
    fi
    
    # Check memory allocation
    local memory_request=$(kubectl get pod -n "$NAMESPACE" "$first_pod" -o json | jq -r '.spec.containers[0].resources.requests.memory // "2Gi"')
    local memory_gb=$(echo "$memory_request" | sed 's/Gi$//' | sed 's/G$//')
    
    if (( $(echo "$memory_gb < 4" | bc -l) )); then
        echo "- Consider increasing memory allocation (current: ${memory_gb}GB)" >> "$report_file"
    fi
    
    # Check storage type
    echo "- Verify storage class is optimized for your workload" >> "$report_file"
    echo "- Consider using NVMe SSDs for best performance" >> "$report_file"
    
    log_success "Performance analysis completed"
    log_info "Report saved to: $report_file"
    
    # Display summary
    log_info "Performance Summary:"
    log_info "  Pods analyzed: $(echo "$pods" | wc -w)"
    log_info "  CPU allocation: ${cpu_cores} cores per pod"
    log_info "  Memory allocation: ${memory_gb}GB per pod"
}

# Generate performance configuration
generate_performance_config() {
    local workload="$1"
    local profile="$2"
    local cpu_cores="${CPU_CORES:-4}"
    local memory_gb="${MEMORY_GB:-8}"
    local storage_type="${STORAGE_TYPE:-ssd}"
    
    log_info "Generating performance configuration for $workload workload with $profile profile"
    
    local config_file="/tmp/redpanda-performance-config-$(date +%Y%m%d-%H%M%S).yaml"
    
    cat << EOF > "$config_file"
# Redpanda Performance Configuration
# Workload Type: $workload
# Performance Profile: $profile
# Generated: $(date)

# Resource Configuration
resources:
  requests:
    cpu: "${cpu_cores}000m"
    memory: "${memory_gb}Gi"
  limits:
    cpu: "${cpu_cores}000m"
    memory: "${memory_gb}Gi"

# Storage Configuration
storage:
  persistentVolume:
    enabled: true
    size: 100Gi
    storageClass: "fast-ssd"  # Adjust based on your storage class

# Redpanda Configuration
config:
  redpanda:
EOF
    
    # Add workload-specific configurations
    case $workload in
        high-throughput)
            cat << EOF >> "$config_file"
    # High Throughput Optimizations
    log_segment_size: 1073741824  # 1GB segments
    log_retention_ms: 604800000   # 7 days
    batch_max_bytes: 1048576      # 1MB batches
    socket_send_buffer_size: 131072
    socket_receive_buffer_size: 131072
    group_max_session_timeout_ms: 300000
    fetch_max_bytes: 52428800     # 50MB
    
    # Compaction settings for high throughput
    compaction_ctrl_update_interval_ms: 10000
    log_compaction_interval_ms: 10000
EOF
            ;;
        low-latency)
            cat << EOF >> "$config_file"
    # Low Latency Optimizations
    log_segment_size: 134217728   # 128MB segments
    batch_max_bytes: 16384        # 16KB batches
    linger_ms: 0                  # No batching delay
    socket_send_buffer_size: 65536
    socket_receive_buffer_size: 65536
    group_max_session_timeout_ms: 30000
    fetch_max_bytes: 1048576      # 1MB
    
    # Reduce background activity
    compaction_ctrl_update_interval_ms: 30000
    log_compaction_interval_ms: 30000
EOF
            ;;
        balanced)
            cat << EOF >> "$config_file"
    # Balanced Configuration
    log_segment_size: 536870912   # 512MB segments
    log_retention_ms: 604800000   # 7 days
    batch_max_bytes: 262144       # 256KB batches
    socket_send_buffer_size: 65536
    socket_receive_buffer_size: 65536
    group_max_session_timeout_ms: 180000
    fetch_max_bytes: 10485760     # 10MB
    
    # Moderate compaction settings
    compaction_ctrl_update_interval_ms: 15000
    log_compaction_interval_ms: 15000
EOF
            ;;
        batch-processing)
            cat << EOF >> "$config_file"
    # Batch Processing Optimizations
    log_segment_size: 2147483648  # 2GB segments
    log_retention_ms: 2592000000  # 30 days
    batch_max_bytes: 2097152      # 2MB batches
    socket_send_buffer_size: 262144
    socket_receive_buffer_size: 262144
    group_max_session_timeout_ms: 600000
    fetch_max_bytes: 104857600    # 100MB
    
    # Less frequent compaction for batch workloads
    compaction_ctrl_update_interval_ms: 60000
    log_compaction_interval_ms: 60000
EOF
            ;;
        streaming)
            cat << EOF >> "$config_file"
    # Streaming Optimizations
    log_segment_size: 268435456   # 256MB segments
    log_retention_ms: 86400000    # 1 day
    batch_max_bytes: 65536        # 64KB batches
    linger_ms: 5                  # Small batching delay
    socket_send_buffer_size: 131072
    socket_receive_buffer_size: 131072
    group_max_session_timeout_ms: 60000
    fetch_max_bytes: 5242880      # 5MB
    
    # Frequent compaction for streaming
    compaction_ctrl_update_interval_ms: 5000
    log_compaction_interval_ms: 5000
EOF
            ;;
        analytics)
            cat << EOF >> "$config_file"
    # Analytics Optimizations
    log_segment_size: 1073741824  # 1GB segments
    log_retention_ms: 7776000000  # 90 days
    batch_max_bytes: 1048576      # 1MB batches
    socket_send_buffer_size: 262144
    socket_receive_buffer_size: 262144
    group_max_session_timeout_ms: 900000
    fetch_max_bytes: 52428800     # 50MB
    
    # Infrequent compaction for analytics
    compaction_ctrl_update_interval_ms: 120000
    log_compaction_interval_ms: 120000
EOF
            ;;
    esac
    
    # Add profile-specific settings
    case $profile in
        development)
            cat << EOF >> "$config_file"
    
    # Development Profile Settings
    developer_mode: true
    auto_create_topics_enabled: true
    default_topic_replications: 1
EOF
            ;;
        production)
            cat << EOF >> "$config_file"
    
    # Production Profile Settings
    developer_mode: false
    auto_create_topics_enabled: false
    default_topic_replications: 3
    enable_transactions: true
    enable_idempotence: true
EOF
            ;;
        high-performance)
            cat << EOF >> "$config_file"
    
    # High Performance Profile Settings
    developer_mode: false
    auto_create_topics_enabled: false
    default_topic_replications: 3
    enable_transactions: true
    enable_idempotence: true
    
    # Performance optimizations
    disable_metrics: false
    disable_public_metrics: false
    kafka_batch_max_bytes: 1048576
EOF
            ;;
        resource-constrained)
            cat << EOF >> "$config_file"
    
    # Resource Constrained Profile Settings
    developer_mode: false
    auto_create_topics_enabled: false
    default_topic_replications: 2
    
    # Resource optimizations
    log_segment_size: 67108864    # 64MB segments
    batch_max_bytes: 32768        # 32KB batches
    compaction_ctrl_update_interval_ms: 60000
EOF
            ;;
    esac
    
    # Add JVM settings based on memory allocation
    local heap_size=$((memory_gb * 1024 / 4))  # 25% of total memory for heap
    
    cat << EOF >> "$config_file"

# JVM Configuration
jvm:
  heap_size: "${heap_size}m"
  gc_args:
    - "-XX:+UseG1GC"
    - "-XX:MaxGCPauseMillis=200"
    - "-XX:+UnlockExperimentalVMOptions"
    - "-XX:+UseJVMCICompiler"

# Monitoring Configuration
monitoring:
  enabled: true
  serviceMonitor:
    enabled: true
  prometheusRule:
    enabled: true

# Network Configuration
service:
  type: ClusterIP
  ports:
    kafka: 9092
    admin: 9644
    rpc: 33145

# Pod Configuration
podAntiAffinity:
  type: hard
  topologyKey: kubernetes.io/hostname

# Update Strategy
statefulset:
  updateStrategy:
    type: RollingUpdate
    rollingUpdate:
      partition: 0
EOF
    
    log_success "Performance configuration generated: $config_file"
    echo "$config_file"
}

# Apply performance tuning
apply_tuning() {
    local workload="$WORKLOAD_TYPE"
    local profile="$PERFORMANCE_PROFILE"
    
    log_info "Applying performance tuning for $workload workload with $profile profile"
    
    # Backup current configuration if requested
    if [ "$BACKUP_CURRENT" = "true" ]; then
        local backup_file="/tmp/redpanda-config-backup-$(date +%Y%m%d-%H%M%S).yaml"
        helm get values "$RELEASE_NAME" -n "$NAMESPACE" > "$backup_file"
        log_info "Current configuration backed up to: $backup_file"
    fi
    
    # Generate optimized configuration
    local config_file=$(generate_performance_config "$workload" "$profile")
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would apply configuration from: $config_file"
        log_info "[DRY RUN] Configuration preview:"
        head -20 "$config_file"
        return
    fi
    
    # Apply the configuration
    log_info "Applying performance tuning configuration..."
    
    if helm upgrade "$RELEASE_NAME" "$CHART_PATH" -n "$NAMESPACE" -f "$config_file" --timeout 600s; then
        log_success "Performance tuning applied successfully"
        
        # Wait for rollout to complete if requested
        if [ "$APPLY_IMMEDIATELY" = "true" ]; then
            log_info "Waiting for rollout to complete..."
            kubectl rollout status statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda --timeout=600s
            log_success "Rollout completed"
        fi
    else
        log_error "Failed to apply performance tuning"
        return 1
    fi
    
    # Clean up temporary config file
    rm -f "$config_file"
}

# Run performance benchmarks
run_benchmarks() {
    log_info "Running performance benchmarks..."
    
    local pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || echo "")
    
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local first_pod=$(echo "$pods" | awk '{print $1}')
    local benchmark_report="/tmp/redpanda-benchmark-$(date +%Y%m%d-%H%M%S).txt"
    
    echo "Redpanda Performance Benchmark Report" > "$benchmark_report"
    echo "=====================================" >> "$benchmark_report"
    echo "Benchmark Date: $(date)" >> "$benchmark_report"
    echo "Namespace: $NAMESPACE" >> "$benchmark_report"
    echo "Release: $RELEASE_NAME" >> "$benchmark_report"
    echo "" >> "$benchmark_report"
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would run performance benchmarks"
        return
    fi
    
    # Create test topic
    local test_topic="benchmark-topic-$(date +%s)"
    log_info "Creating test topic: $test_topic"
    
    kubectl exec -n "$NAMESPACE" "$first_pod" -- rpk topic create "$test_topic" --partitions 6 --replicas 3 || {
        log_error "Failed to create test topic"
        return 1
    }
    
    # Producer benchmark
    log_info "Running producer benchmark..."
    echo "Producer Benchmark:" >> "$benchmark_report"
    echo "-------------------" >> "$benchmark_report"
    
    kubectl exec -n "$NAMESPACE" "$first_pod" -- rpk topic produce "$test_topic" --num 10000 --record-size 1024 --throughput 1000 2>&1 | tee -a "$benchmark_report" || {
        log_warning "Producer benchmark failed"
    }
    
    echo "" >> "$benchmark_report"
    
    # Consumer benchmark
    log_info "Running consumer benchmark..."
    echo "Consumer Benchmark:" >> "$benchmark_report"
    echo "-------------------" >> "$benchmark_report"
    
    kubectl exec -n "$NAMESPACE" "$first_pod" -- timeout 30s rpk topic consume "$test_topic" --num 10000 2>&1 | tee -a "$benchmark_report" || {
        log_warning "Consumer benchmark completed or timed out"
    }
    
    echo "" >> "$benchmark_report"
    
    # Cleanup test topic
    kubectl exec -n "$NAMESPACE" "$first_pod" -- rpk topic delete "$test_topic" || {
        log_warning "Failed to cleanup test topic"
    }
    
    # System metrics
    log_info "Collecting system metrics..."
    echo "System Metrics:" >> "$benchmark_report"
    echo "---------------" >> "$benchmark_report"
    
    for pod in $pods; do
        echo "Pod: $pod" >> "$benchmark_report"
        kubectl top pod -n "$NAMESPACE" "$pod" --no-headers 2>/dev/null >> "$benchmark_report" || echo "Metrics not available" >> "$benchmark_report"
        echo "" >> "$benchmark_report"
    done
    
    log_success "Performance benchmarks completed"
    log_info "Benchmark report saved to: $benchmark_report"
}

# Optimize resources based on hardware
optimize_resources() {
    local cpu_cores="${CPU_CORES:-4}"
    local memory_gb="${MEMORY_GB:-8}"
    local storage_type="${STORAGE_TYPE:-ssd}"
    local network_bandwidth="${NETWORK_BANDWIDTH:-1000}"
    
    log_info "Optimizing resources for:"
    log_info "  CPU Cores: $cpu_cores"
    log_info "  Memory: ${memory_gb}GB"
    log_info "  Storage Type: $storage_type"
    log_info "  Network Bandwidth: ${network_bandwidth}Mbps"
    
    # Calculate optimal settings based on hardware
    local optimal_config="/tmp/redpanda-optimal-config-$(date +%Y%m%d-%H%M%S).yaml"
    
    # Base configuration
    cat << EOF > "$optimal_config"
# Hardware-Optimized Redpanda Configuration
# CPU Cores: $cpu_cores
# Memory: ${memory_gb}GB
# Storage: $storage_type
# Network: ${network_bandwidth}Mbps
# Generated: $(date)

resources:
  requests:
    cpu: "${cpu_cores}000m"
    memory: "${memory_gb}Gi"
  limits:
    cpu: "${cpu_cores}000m"
    memory: "${memory_gb}Gi"

config:
  redpanda:
EOF
    
    # CPU-based optimizations
    local io_threads=$((cpu_cores / 2))
    if [ $io_threads -lt 1 ]; then io_threads=1; fi
    if [ $io_threads -gt 8 ]; then io_threads=8; fi
    
    echo "    seastar_io_threads: $io_threads" >> "$optimal_config"
    
    # Memory-based optimizations
    local memory_mb=$((memory_gb * 1024))
    local log_segment_size=$((memory_mb * 1024 * 64))  # 64MB per GB of RAM
    if [ $log_segment_size -gt 1073741824 ]; then log_segment_size=1073741824; fi  # Cap at 1GB
    
    echo "    log_segment_size: $log_segment_size" >> "$optimal_config"
    
    # Storage-based optimizations
    case $storage_type in
        nvme)
            cat << EOF >> "$optimal_config"
    # NVMe SSD optimizations
    log_compaction_interval_ms: 5000
    compaction_ctrl_update_interval_ms: 5000
    fsync_after_write: false
EOF
            ;;
        ssd)
            cat << EOF >> "$optimal_config"
    # SSD optimizations
    log_compaction_interval_ms: 10000
    compaction_ctrl_update_interval_ms: 10000
    fsync_after_write: true
EOF
            ;;
        hdd)
            cat << EOF >> "$optimal_config"
    # HDD optimizations
    log_compaction_interval_ms: 30000
    compaction_ctrl_update_interval_ms: 30000
    fsync_after_write: true
    log_segment_size: 268435456  # Smaller segments for HDD
EOF
            ;;
    esac
    
    # Network-based optimizations
    local socket_buffer_size=65536
    if [ $network_bandwidth -gt 1000 ]; then
        socket_buffer_size=131072
    fi
    if [ $network_bandwidth -gt 10000 ]; then
        socket_buffer_size=262144
    fi
    
    cat << EOF >> "$optimal_config"
    # Network optimizations
    socket_send_buffer_size: $socket_buffer_size
    socket_receive_buffer_size: $socket_buffer_size
EOF
    
    log_success "Resource optimization configuration generated: $optimal_config"
    
    if [ "$APPLY_IMMEDIATELY" = "true" ]; then
        log_info "Applying optimized configuration..."
        
        if [ "$DRY_RUN" = "true" ]; then
            log_info "[DRY RUN] Would apply optimized configuration"
            return
        fi
        
        helm upgrade "$RELEASE_NAME" "$CHART_PATH" -n "$NAMESPACE" -f "$optimal_config" --timeout 600s
        log_success "Optimized configuration applied"
    else
        log_info "Configuration saved to: $optimal_config"
        log_info "Apply with: helm upgrade $RELEASE_NAME $CHART_PATH -n $NAMESPACE -f $optimal_config"
    fi
}

# Validate applied tuning
validate_tuning() {
    log_info "Validating applied performance tuning..."
    
    local pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || echo "")
    
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local first_pod=$(echo "$pods" | awk '{print $1}')
    local validation_report="/tmp/redpanda-tuning-validation-$(date +%Y%m%d-%H%M%S).txt"
    
    echo "Redpanda Tuning Validation Report" > "$validation_report"
    echo "=================================" >> "$validation_report"
    echo "Validation Date: $(date)" >> "$validation_report"
    echo "" >> "$validation_report"
    
    # Check pod status
    echo "Pod Status:" >> "$validation_report"
    echo "-----------" >> "$validation_report"
    kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda >> "$validation_report"
    echo "" >> "$validation_report"
    
    # Check resource allocation
    echo "Resource Allocation:" >> "$validation_report"
    echo "-------------------" >> "$validation_report"
    kubectl describe pod -n "$NAMESPACE" "$first_pod" | grep -A 10 "Requests:" >> "$validation_report"
    echo "" >> "$validation_report"
    
    # Check configuration
    echo "Applied Configuration:" >> "$validation_report"
    echo "---------------------" >> "$validation_report"
    kubectl exec -n "$NAMESPACE" "$first_pod" -- rpk cluster config list 2>/dev/null >> "$validation_report" || {
        echo "Failed to retrieve configuration" >> "$validation_report"
    }
    
    # Performance validation
    echo "" >> "$validation_report"
    echo "Performance Validation:" >> "$validation_report"
    echo "----------------------" >> "$validation_report"
    
    # Check if pods are ready
    local ready_pods=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[?(@.status.phase=="Running")].metadata.name}' | wc -w)
    local total_pods=$(echo "$pods" | wc -w)
    
    echo "Ready pods: $ready_pods/$total_pods" >> "$validation_report"
    
    if [ "$ready_pods" -eq "$total_pods" ]; then
        echo "✓ All pods are running" >> "$validation_report"
        log_success "All pods are running"
    else
        echo "✗ Some pods are not ready" >> "$validation_report"
        log_warning "Some pods are not ready"
    fi
    
    log_success "Tuning validation completed"
    log_info "Validation report saved to: $validation_report"
}

# Reset to default configuration
reset_to_defaults() {
    log_warning "Resetting to default configuration..."
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would reset to default configuration"
        return
    fi
    
    # Confirm reset
    read -p "This will reset all performance tuning. Continue? (yes/no): " -r
    if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
        log_info "Reset cancelled"
        return
    fi
    
    # Reset using default values
    helm upgrade "$RELEASE_NAME" "$CHART_PATH" -n "$NAMESPACE" --reset-values --timeout 600s
    
    log_success "Configuration reset to defaults"
}

# Parse command line arguments
CPU_CORES=""
MEMORY_GB=""
STORAGE_TYPE=""
NETWORK_BANDWIDTH=""
APPLY_IMMEDIATELY=false
BACKUP_CURRENT=false
DRY_RUN=false
COMMAND=""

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
        -c|--chart)
            CHART_PATH="$2"
            shift 2
            ;;
        -f|--values)
            VALUES_FILE="$2"
            shift 2
            ;;
        -w|--workload-type)
            WORKLOAD_TYPE="$2"
            shift 2
            ;;
        -p|--profile)
            PERFORMANCE_PROFILE="$2"
            shift 2
            ;;
        --cpu-cores)
            CPU_CORES="$2"
            shift 2
            ;;
        --memory-gb)
            MEMORY_GB="$2"
            shift 2
            ;;
        --storage-type)
            STORAGE_TYPE="$2"
            shift 2
            ;;
        --network-bandwidth)
            NETWORK_BANDWIDTH="$2"
            shift 2
            ;;
        --apply-immediately)
            APPLY_IMMEDIATELY=true
            shift
            ;;
        --backup-current)
            BACKUP_CURRENT=true
            shift
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        -h|--help)
            show_help
            exit 0
            ;;
        analyze-performance|apply-tuning|create-template|benchmark|optimize-resources|tune-for-workload|generate-config|validate-tuning|reset-to-defaults|export-metrics)
            COMMAND="$1"
            shift
            ;;
        *)
            log_error "Unknown option: $1"
            show_help
            exit 1
            ;;
    esac
done

# Validate command
if [ -z "$COMMAND" ]; then
    log_error "No command specified"
    show_help
    exit 1
fi

# Main execution
validate_prerequisites

case $COMMAND in
    analyze-performance)
        analyze_performance
        ;;
    apply-tuning)
        apply_tuning
        ;;
    create-template)
        config_file=$(generate_performance_config "$WORKLOAD_TYPE" "$PERFORMANCE_PROFILE")
        log_success "Performance template created: $config_file"
        ;;
    benchmark)
        run_benchmarks
        ;;
    optimize-resources)
        optimize_resources
        ;;
    tune-for-workload)
        apply_tuning
        ;;
    generate-config)
        config_file=$(generate_performance_config "$WORKLOAD_TYPE" "$PERFORMANCE_PROFILE")
        log_success "Configuration generated: $config_file"
        ;;
    validate-tuning)
        validate_tuning
        ;;
    reset-to-defaults)
        reset_to_defaults
        ;;
    export-metrics)
        log_info "Exporting performance metrics..."
        analyze_performance
        run_benchmarks
        ;;
    *)
        log_error "Unknown command: $COMMAND"
        show_help
        exit 1
        ;;
esac