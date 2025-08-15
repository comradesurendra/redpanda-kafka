#!/bin/bash

# Redpanda Log Management and Cleanup Script
# This script provides automated log rotation and cleanup functionality

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
LOG_RETENTION_DAYS="${LOG_RETENTION_DAYS:-7}"
LOG_SIZE_LIMIT="${LOG_SIZE_LIMIT:-1Gi}"
CLEANUP_SCHEDULE="${CLEANUP_SCHEDULE:-daily}"
ARCHIVE_LOGS="${ARCHIVE_LOGS:-false}"
ARCHIVE_LOCATION="${ARCHIVE_LOCATION:-/tmp/redpanda-log-archives}"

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
Redpanda Log Management and Cleanup Script

USAGE:
    $0 [OPTIONS] COMMAND

COMMANDS:
    rotate-logs             Rotate Redpanda logs manually
    cleanup-logs            Clean up old logs based on retention policy
    archive-logs            Archive logs before cleanup
    setup-logrotate         Set up automated log rotation
    setup-cleanup-job       Set up automated cleanup CronJob
    show-log-usage          Show current log disk usage
    configure-retention     Configure log retention settings
    emergency-cleanup       Emergency cleanup when disk space is critical
    export-logs             Export logs for analysis
    monitor-log-growth      Monitor log growth patterns

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE          Helm release name (default: redpanda)
    --retention-days DAYS          Log retention in days (default: 7)
    --size-limit SIZE              Log size limit (default: 1Gi)
    --archive-location PATH        Archive location (default: /tmp/redpanda-log-archives)
    --enable-archive               Enable log archiving before cleanup
    --compression                  Enable log compression
    --schedule SCHEDULE            Cleanup schedule (daily/weekly/hourly)
    --emergency-threshold PCT      Emergency cleanup threshold percentage (default: 90)
    --dry-run                      Show what would be done without executing
    -h, --help                     Show this help message

EXAMPLES:
    # Rotate logs manually
    $0 rotate-logs

    # Clean up logs older than 7 days
    $0 cleanup-logs

    # Archive logs before cleanup
    $0 --enable-archive archive-logs

    # Set up automated daily cleanup
    $0 --schedule daily setup-cleanup-job

    # Show current log usage
    $0 show-log-usage

    # Emergency cleanup when disk is 95% full
    $0 --emergency-threshold 95 emergency-cleanup

    # Export logs for analysis
    $0 export-logs

EOF
}

# Validate prerequisites
validate_prerequisites() {
    log_info "Validating prerequisites..."
    
    local missing_tools=()
    
    if ! command -v kubectl &> /dev/null; then
        missing_tools+=("kubectl")
    fi
    
    if ! command -v jq &> /dev/null; then
        missing_tools+=("jq")
    fi
    
    if ! command -v du &> /dev/null; then
        missing_tools+=("du")
    fi
    
    if ! command -v find &> /dev/null; then
        missing_tools+=("find")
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

# Get Redpanda pods
get_redpanda_pods() {
    kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || echo ""
}

# Convert size to bytes
size_to_bytes() {
    local size="$1"
    local number=$(echo "$size" | sed 's/[^0-9.]//g')
    local unit=$(echo "$size" | sed 's/[0-9.]//g' | tr '[:lower:]' '[:upper:]')
    
    case $unit in
        "B"|"")
            echo "$number"
            ;;
        "K"|"KB"|"KI"|"KIB")
            echo "$number * 1024" | bc -l | cut -d. -f1
            ;;
        "M"|"MB"|"MI"|"MIB")
            echo "$number * 1024 * 1024" | bc -l | cut -d. -f1
            ;;
        "G"|"GB"|"GI"|"GIB")
            echo "$number * 1024 * 1024 * 1024" | bc -l | cut -d. -f1
            ;;
        *)
            echo "$number"
            ;;
    esac
}

# Show log usage
show_log_usage() {
    log_info "Analyzing log disk usage..."
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local total_log_size=0
    
    for pod in $pods; do
        log_info "Checking log usage for pod: $pod"
        
        # Get log directory usage
        local log_usage=$(kubectl exec -n "$NAMESPACE" "$pod" -- du -sh /var/lib/redpanda/data 2>/dev/null | cut -f1 || echo "0")
        local container_logs=$(kubectl logs --tail=0 -n "$NAMESPACE" "$pod" --timestamps 2>/dev/null | wc -c || echo "0")
        
        log_info "  Data directory: $log_usage"
        log_info "  Container logs: $(echo "scale=2; $container_logs / 1024 / 1024" | bc -l)MB"
        
        # Get disk usage percentage
        local disk_usage=$(kubectl exec -n "$NAMESPACE" "$pod" -- df -h /var/lib/redpanda/data 2>/dev/null | tail -1 | awk '{print $5}' | sed 's/%//' || echo "0")
        log_info "  Disk usage: ${disk_usage}%"
        
        if [ "$disk_usage" -gt 80 ]; then
            log_warning "  High disk usage detected!"
        fi
    done
    
    log_success "Log usage analysis completed"
}

# Rotate logs manually
rotate_logs() {
    log_info "Starting manual log rotation..."
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    for pod in $pods; do
        log_info "Rotating logs for pod: $pod"
        
        if [ "$DRY_RUN" = "true" ]; then
            log_info "[DRY RUN] Would rotate logs for pod: $pod"
            continue
        fi
        
        # Send SIGUSR1 to Redpanda process to trigger log rotation
        kubectl exec -n "$NAMESPACE" "$pod" -- pkill -USR1 redpanda || {
            log_warning "Failed to send rotation signal to $pod, trying alternative method"
            
            # Alternative: restart the pod to force log rotation
            kubectl delete pod -n "$NAMESPACE" "$pod" --grace-period=30 || {
                log_error "Failed to restart pod $pod for log rotation"
                continue
            }
            
            # Wait for pod to be ready again
            kubectl wait --for=condition=ready pod -n "$NAMESPACE" "$pod" --timeout=300s || {
                log_error "Pod $pod did not become ready after restart"
                continue
            }
        }
        
        log_success "Log rotation completed for pod: $pod"
    done
    
    log_success "Manual log rotation completed"
}

# Archive logs
archive_logs() {
    log_info "Starting log archiving..."
    
    if [ ! -d "$ARCHIVE_LOCATION" ]; then
        mkdir -p "$ARCHIVE_LOCATION"
        log_info "Created archive directory: $ARCHIVE_LOCATION"
    fi
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local archive_timestamp=$(date +"%Y%m%d-%H%M%S")
    
    for pod in $pods; do
        log_info "Archiving logs for pod: $pod"
        
        if [ "$DRY_RUN" = "true" ]; then
            log_info "[DRY RUN] Would archive logs for pod: $pod"
            continue
        fi
        
        # Archive container logs
        local container_log_file="$ARCHIVE_LOCATION/${pod}-container-${archive_timestamp}.log"
        kubectl logs -n "$NAMESPACE" "$pod" --timestamps > "$container_log_file" 2>/dev/null || {
            log_warning "Failed to archive container logs for $pod"
        }
        
        # Archive Redpanda data logs (if accessible)
        kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.log" -type f -exec tar czf - {} + 2>/dev/null | \
            cat > "$ARCHIVE_LOCATION/${pod}-data-${archive_timestamp}.tar.gz" || {
            log_warning "Failed to archive data logs for $pod"
        }
        
        # Compress container logs if compression is enabled
        if [ "$COMPRESSION" = "true" ] && [ -f "$container_log_file" ]; then
            gzip "$container_log_file"
            log_info "Compressed container logs: ${container_log_file}.gz"
        fi
        
        log_success "Log archiving completed for pod: $pod"
    done
    
    log_success "Log archiving completed"
    log_info "Archives stored in: $ARCHIVE_LOCATION"
}

# Clean up old logs
cleanup_logs() {
    log_info "Starting log cleanup (retention: $LOG_RETENTION_DAYS days)..."
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    for pod in $pods; do
        log_info "Cleaning up logs for pod: $pod"
        
        if [ "$DRY_RUN" = "true" ]; then
            log_info "[DRY RUN] Would clean up logs older than $LOG_RETENTION_DAYS days for pod: $pod"
            continue
        fi
        
        # Clean up old log files in data directory
        kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.log" -type f -mtime +$LOG_RETENTION_DAYS -delete 2>/dev/null || {
            log_warning "Failed to clean up data logs for $pod"
        }
        
        # Clean up old log segments
        kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.log.*" -type f -mtime +$LOG_RETENTION_DAYS -delete 2>/dev/null || {
            log_warning "Failed to clean up log segments for $pod"
        }
        
        # Clean up old index files
        kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.index" -type f -mtime +$LOG_RETENTION_DAYS -delete 2>/dev/null || {
            log_warning "Failed to clean up index files for $pod"
        }
        
        log_success "Log cleanup completed for pod: $pod"
    done
    
    # Clean up old archives if archiving is enabled
    if [ "$ARCHIVE_LOGS" = "true" ] && [ -d "$ARCHIVE_LOCATION" ]; then
        log_info "Cleaning up old archives..."
        find "$ARCHIVE_LOCATION" -type f -mtime +$LOG_RETENTION_DAYS -delete 2>/dev/null || {
            log_warning "Failed to clean up old archives"
        }
    fi
    
    log_success "Log cleanup completed"
}

# Emergency cleanup
emergency_cleanup() {
    local threshold="${EMERGENCY_THRESHOLD:-90}"
    
    log_warning "Starting emergency cleanup (threshold: ${threshold}%)"
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    for pod in $pods; do
        # Check disk usage
        local disk_usage=$(kubectl exec -n "$NAMESPACE" "$pod" -- df -h /var/lib/redpanda/data 2>/dev/null | tail -1 | awk '{print $5}' | sed 's/%//' || echo "0")
        
        if [ "$disk_usage" -ge "$threshold" ]; then
            log_warning "Emergency cleanup needed for pod $pod (disk usage: ${disk_usage}%)"
            
            if [ "$DRY_RUN" = "true" ]; then
                log_info "[DRY RUN] Would perform emergency cleanup for pod: $pod"
                continue
            fi
            
            # Aggressive cleanup - remove logs older than 1 day
            kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.log" -type f -mtime +1 -delete 2>/dev/null || true
            kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.log.*" -type f -mtime +1 -delete 2>/dev/null || true
            kubectl exec -n "$NAMESPACE" "$pod" -- find /var/lib/redpanda/data -name "*.index" -type f -mtime +1 -delete 2>/dev/null || true
            
            # Clean up temporary files
            kubectl exec -n "$NAMESPACE" "$pod" -- find /tmp -name "*redpanda*" -type f -mtime +0 -delete 2>/dev/null || true
            
            # Force log rotation
            kubectl exec -n "$NAMESPACE" "$pod" -- pkill -USR1 redpanda || true
            
            log_warning "Emergency cleanup completed for pod: $pod"
        else
            log_info "Pod $pod disk usage is acceptable (${disk_usage}%)"
        fi
    done
    
    log_success "Emergency cleanup completed"
}

# Configure log retention in Redpanda
configure_retention() {
    log_info "Configuring log retention settings..."
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local pod=$(echo "$pods" | awk '{print $1}')
    
    # Configure global log retention
    local retention_ms=$((LOG_RETENTION_DAYS * 24 * 60 * 60 * 1000))
    local size_limit_bytes=$(size_to_bytes "$LOG_SIZE_LIMIT")
    
    log_info "Setting retention to $LOG_RETENTION_DAYS days (${retention_ms}ms) and size limit to $LOG_SIZE_LIMIT (${size_limit_bytes} bytes)"
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would configure retention settings"
        return
    fi
    
    # Set cluster-wide retention settings
    kubectl exec -n "$NAMESPACE" "$pod" -- rpk cluster config set log_retention_ms "$retention_ms" || {
        log_warning "Failed to set log retention time"
    }
    
    kubectl exec -n "$NAMESPACE" "$pod" -- rpk cluster config set log_segment_size "$size_limit_bytes" || {
        log_warning "Failed to set log segment size"
    }
    
    # Set cleanup policy
    kubectl exec -n "$NAMESPACE" "$pod" -- rpk cluster config set log_cleanup_policy "delete" || {
        log_warning "Failed to set cleanup policy"
    }
    
    log_success "Log retention configuration completed"
}

# Set up automated cleanup job
setup_cleanup_job() {
    log_info "Setting up automated log cleanup CronJob..."
    
    local cron_schedule
    case $CLEANUP_SCHEDULE in
        hourly)
            cron_schedule="0 * * * *"
            ;;
        daily)
            cron_schedule="0 2 * * *"
            ;;
        weekly)
            cron_schedule="0 2 * * 0"
            ;;
        *)
            cron_schedule="$CLEANUP_SCHEDULE"
            ;;
    esac
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would create CronJob with schedule: $cron_schedule"
        return
    fi
    
    # Create CronJob for automated cleanup
    cat << EOF | kubectl apply -f -
apiVersion: batch/v1
kind: CronJob
metadata:
  name: redpanda-log-cleanup
  namespace: $NAMESPACE
spec:
  schedule: "$cron_schedule"
  jobTemplate:
    spec:
      template:
        spec:
          containers:
          - name: log-cleanup
            image: alpine:latest
            command: ["/bin/sh"]
            args:
            - -c
            - |
              apk add --no-cache curl kubectl bc
              # Download log management script
              curl -o /tmp/log-management.sh https://raw.githubusercontent.com/your-repo/redpanda-k8s/main/scripts/log-management.sh
              chmod +x /tmp/log-management.sh
              # Run cleanup
              /tmp/log-management.sh cleanup-logs
              # Archive logs if enabled
              if [ "$ARCHIVE_LOGS" = "true" ]; then
                /tmp/log-management.sh archive-logs
              fi
            env:
            - name: NAMESPACE
              value: "$NAMESPACE"
            - name: RELEASE_NAME
              value: "$RELEASE_NAME"
            - name: LOG_RETENTION_DAYS
              value: "$LOG_RETENTION_DAYS"
            - name: ARCHIVE_LOGS
              value: "$ARCHIVE_LOGS"
            - name: ARCHIVE_LOCATION
              value: "$ARCHIVE_LOCATION"
            volumeMounts:
            - name: archive-storage
              mountPath: $ARCHIVE_LOCATION
          volumes:
          - name: archive-storage
            persistentVolumeClaim:
              claimName: redpanda-log-archive-pvc
          restartPolicy: OnFailure
  successfulJobsHistoryLimit: 3
  failedJobsHistoryLimit: 1
EOF
    
    log_success "Automated log cleanup CronJob created"
    log_info "Schedule: $cron_schedule"
    log_info "To modify the schedule, edit the CronJob: kubectl edit cronjob redpanda-log-cleanup -n $NAMESPACE"
}

# Export logs for analysis
export_logs() {
    local export_dir="/tmp/redpanda-log-export-$(date +%Y%m%d-%H%M%S)"
    
    log_info "Exporting logs for analysis to: $export_dir"
    mkdir -p "$export_dir"
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    for pod in $pods; do
        log_info "Exporting logs for pod: $pod"
        
        if [ "$DRY_RUN" = "true" ]; then
            log_info "[DRY RUN] Would export logs for pod: $pod"
            continue
        fi
        
        # Export container logs
        kubectl logs -n "$NAMESPACE" "$pod" --timestamps > "$export_dir/${pod}-container.log" 2>/dev/null || {
            log_warning "Failed to export container logs for $pod"
        }
        
        # Export previous container logs if available
        kubectl logs -n "$NAMESPACE" "$pod" --previous --timestamps > "$export_dir/${pod}-previous.log" 2>/dev/null || {
            log_info "No previous logs available for $pod"
        }
        
        # Export pod description
        kubectl describe pod -n "$NAMESPACE" "$pod" > "$export_dir/${pod}-description.txt" 2>/dev/null || {
            log_warning "Failed to export pod description for $pod"
        }
        
        # Export events related to the pod
        kubectl get events -n "$NAMESPACE" --field-selector involvedObject.name="$pod" > "$export_dir/${pod}-events.txt" 2>/dev/null || {
            log_warning "Failed to export events for $pod"
        }
    done
    
    # Create summary report
    cat << EOF > "$export_dir/export-summary.txt"
Redpanda Log Export Summary
===========================
Export Date: $(date)
Namespace: $NAMESPACE
Release: $RELEASE_NAME
Pods Exported: $(echo "$pods" | wc -w)

Pod List:
$(echo "$pods" | tr ' ' '\n' | sed 's/^/- /')

Files Exported:
$(find "$export_dir" -type f -name "*.log" -o -name "*.txt" | sort)
EOF
    
    log_success "Log export completed"
    log_info "Exported logs available in: $export_dir"
}

# Monitor log growth patterns
monitor_log_growth() {
    log_info "Monitoring log growth patterns..."
    
    local pods=$(get_redpanda_pods)
    if [ -z "$pods" ]; then
        log_error "No Redpanda pods found"
        return 1
    fi
    
    local monitoring_duration="${MONITORING_DURATION:-300}"  # 5 minutes default
    local check_interval="${CHECK_INTERVAL:-30}"             # 30 seconds default
    local iterations=$((monitoring_duration / check_interval))
    
    log_info "Monitoring for $monitoring_duration seconds (checking every $check_interval seconds)"
    
    # Create monitoring report
    local report_file="/tmp/redpanda-log-growth-$(date +%Y%m%d-%H%M%S).txt"
    echo "Redpanda Log Growth Monitoring Report" > "$report_file"
    echo "=====================================" >> "$report_file"
    echo "Start Time: $(date)" >> "$report_file"
    echo "Monitoring Duration: $monitoring_duration seconds" >> "$report_file"
    echo "Check Interval: $check_interval seconds" >> "$report_file"
    echo "" >> "$report_file"
    
    for i in $(seq 1 $iterations); do
        local timestamp=$(date)
        echo "Check $i at $timestamp:" >> "$report_file"
        
        for pod in $pods; do
            local log_size=$(kubectl exec -n "$NAMESPACE" "$pod" -- du -s /var/lib/redpanda/data 2>/dev/null | cut -f1 || echo "0")
            local disk_usage=$(kubectl exec -n "$NAMESPACE" "$pod" -- df -h /var/lib/redpanda/data 2>/dev/null | tail -1 | awk '{print $5}' || echo "0%")
            
            echo "  $pod: ${log_size}KB, disk usage: $disk_usage" >> "$report_file"
            log_info "  $pod: ${log_size}KB, disk usage: $disk_usage"
        done
        
        echo "" >> "$report_file"
        
        if [ $i -lt $iterations ]; then
            sleep $check_interval
        fi
    done
    
    echo "End Time: $(date)" >> "$report_file"
    
    log_success "Log growth monitoring completed"
    log_info "Monitoring report saved to: $report_file"
}

# Parse command line arguments
ARCHIVE_LOGS=false
COMPRESSION=false
DRY_RUN=false
EMERGENCY_THRESHOLD=90
MONITORING_DURATION=300
CHECK_INTERVAL=30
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
        --retention-days)
            LOG_RETENTION_DAYS="$2"
            shift 2
            ;;
        --size-limit)
            LOG_SIZE_LIMIT="$2"
            shift 2
            ;;
        --archive-location)
            ARCHIVE_LOCATION="$2"
            shift 2
            ;;
        --enable-archive)
            ARCHIVE_LOGS=true
            shift
            ;;
        --compression)
            COMPRESSION=true
            shift
            ;;
        --schedule)
            CLEANUP_SCHEDULE="$2"
            shift 2
            ;;
        --emergency-threshold)
            EMERGENCY_THRESHOLD="$2"
            shift 2
            ;;
        --monitoring-duration)
            MONITORING_DURATION="$2"
            shift 2
            ;;
        --check-interval)
            CHECK_INTERVAL="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN=true
            shift
            ;;
        -h|--help)
            show_help
            exit 0
            ;;
        rotate-logs|cleanup-logs|archive-logs|setup-logrotate|setup-cleanup-job|show-log-usage|configure-retention|emergency-cleanup|export-logs|monitor-log-growth)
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
    rotate-logs)
        rotate_logs
        ;;
    cleanup-logs)
        cleanup_logs
        ;;
    archive-logs)
        archive_logs
        ;;
    setup-logrotate)
        log_info "Setting up log rotation configuration..."
        configure_retention
        setup_cleanup_job
        ;;
    setup-cleanup-job)
        setup_cleanup_job
        ;;
    show-log-usage)
        show_log_usage
        ;;
    configure-retention)
        configure_retention
        ;;
    emergency-cleanup)
        emergency_cleanup
        ;;
    export-logs)
        export_logs
        ;;
    monitor-log-growth)
        monitor_log_growth
        ;;
    *)
        log_error "Unknown command: $COMMAND"
        show_help
        exit 1
        ;;
esac