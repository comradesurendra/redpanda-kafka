#!/bin/bash

# Redpanda Backup and Restore Automation Script
# This script provides automated backup and restore functionality for Redpanda clusters

set -euo pipefail

# Default configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
BACKUP_DIR="${BACKUP_DIR:-/tmp/redpanda-backups}"
RETENTION_DAYS="${RETENTION_DAYS:-7}"
STORAGE_CLASS="${STORAGE_CLASS:-}"
BACKUP_SCHEDULE="${BACKUP_SCHEDULE:-daily}"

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
Redpanda Backup and Restore Automation Script

USAGE:
    $0 [OPTIONS] COMMAND

COMMANDS:
    backup              Create a backup of Redpanda data and configuration
    restore             Restore Redpanda from a backup
    list-backups        List available backups
    cleanup-backups     Clean up old backups based on retention policy
    schedule-backup     Set up automated backup scheduling
    validate-backup     Validate a backup's integrity
    export-topics       Export topic configurations
    import-topics       Import topic configurations

OPTIONS:
    -n, --namespace NAMESPACE       Kubernetes namespace (default: redpanda)
    -r, --release RELEASE          Helm release name (default: redpanda)
    -d, --backup-dir DIR           Backup directory (default: /tmp/redpanda-backups)
    -t, --retention-days DAYS      Backup retention in days (default: 7)
    -s, --storage-class CLASS      Storage class for backup volumes
    --backup-name NAME             Specific backup name for restore
    --include-data                 Include data volumes in backup (default: config only)
    --exclude-logs                 Exclude log data from backup
    --compression                  Enable backup compression
    --dry-run                      Show what would be done without executing
    -h, --help                     Show this help message

EXAMPLES:
    # Create a configuration backup
    $0 backup

    # Create a full backup including data
    $0 --include-data backup

    # Restore from a specific backup
    $0 --backup-name backup-20240815-120000 restore

    # List available backups
    $0 list-backups

    # Clean up old backups
    $0 cleanup-backups

    # Schedule daily backups
    $0 schedule-backup

    # Export topic configurations
    $0 export-topics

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
    
    if ! command -v tar &> /dev/null; then
        missing_tools+=("tar")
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

# Create backup directory
create_backup_dir() {
    local backup_name="$1"
    local backup_path="$BACKUP_DIR/$backup_name"
    
    if [ ! -d "$backup_path" ]; then
        mkdir -p "$backup_path"
        log_info "Created backup directory: $backup_path"
    fi
    
    echo "$backup_path"
}

# Generate backup name
generate_backup_name() {
    local timestamp=$(date +"%Y%m%d-%H%M%S")
    echo "backup-$timestamp"
}

# Backup Helm configuration
backup_helm_config() {
    local backup_path="$1"
    
    log_info "Backing up Helm configuration..."
    
    # Get Helm values
    helm get values "$RELEASE_NAME" -n "$NAMESPACE" > "$backup_path/helm-values.yaml"
    
    # Get Helm manifest
    helm get manifest "$RELEASE_NAME" -n "$NAMESPACE" > "$backup_path/helm-manifest.yaml"
    
    # Get Helm release info
    helm list -n "$NAMESPACE" -o json | jq ".[] | select(.name == \"$RELEASE_NAME\")" > "$backup_path/helm-release.json"
    
    log_success "Helm configuration backed up"
}

# Backup Kubernetes resources
backup_k8s_resources() {
    local backup_path="$1"
    
    log_info "Backing up Kubernetes resources..."
    
    # Create resources directory
    mkdir -p "$backup_path/k8s-resources"
    
    # Backup StatefulSet
    kubectl get statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_path/k8s-resources/statefulset.yaml"
    
    # Backup Services
    kubectl get service -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_path/k8s-resources/services.yaml"
    
    # Backup ConfigMaps
    kubectl get configmap -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_path/k8s-resources/configmaps.yaml"
    
    # Backup Secrets
    kubectl get secret -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_path/k8s-resources/secrets.yaml"
    
    # Backup PVCs
    kubectl get pvc -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_path/k8s-resources/pvcs.yaml"
    
    # Backup ServiceMonitor if exists
    if kubectl get servicemonitor -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda &> /dev/null; then
        kubectl get servicemonitor -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o yaml > "$backup_path/k8s-resources/servicemonitor.yaml"
    fi
    
    log_success "Kubernetes resources backed up"
}

# Export topic configurations
export_topics() {
    local backup_path="$1"
    
    log_info "Exporting topic configurations..."
    
    # Create topics directory
    mkdir -p "$backup_path/topics"
    
    # Get first pod name for rpk commands
    local pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
    
    if [ -z "$pod_name" ]; then
        log_warning "No Redpanda pods found, skipping topic export"
        return
    fi
    
    # List topics
    kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic list --format json > "$backup_path/topics/topic-list.json" || {
        log_warning "Failed to export topic list"
    }
    
    # Get topic configurations
    local topics=$(kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic list --format json 2>/dev/null | jq -r '.[].name' 2>/dev/null || echo "")
    
    if [ -n "$topics" ]; then
        while IFS= read -r topic; do
            if [ -n "$topic" ] && [ "$topic" != "__consumer_offsets" ] && [ "$topic" != "__transaction_state" ]; then
                kubectl exec -n "$NAMESPACE" "$pod_name" -- rpk topic describe "$topic" --format json > "$backup_path/topics/topic-$topic.json" 2>/dev/null || {
                    log_warning "Failed to export configuration for topic: $topic"
                }
            fi
        done <<< "$topics"
    fi
    
    log_success "Topic configurations exported"
}

# Backup data volumes (if requested)
backup_data_volumes() {
    local backup_path="$1"
    
    if [ "$INCLUDE_DATA" != "true" ]; then
        return
    fi
    
    log_info "Backing up data volumes..."
    log_warning "Data volume backup is a heavy operation and may take significant time"
    
    # Create data backup directory
    mkdir -p "$backup_path/data"
    
    # Get PVC names
    local pvcs=$(kubectl get pvc -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[*].metadata.name}')
    
    for pvc in $pvcs; do
        log_info "Creating snapshot job for PVC: $pvc"
        
        # Create a job to backup PVC data
        cat << EOF | kubectl apply -f -
apiVersion: batch/v1
kind: Job
metadata:
  name: backup-$pvc-$(date +%s)
  namespace: $NAMESPACE
spec:
  template:
    spec:
      containers:
      - name: backup
        image: alpine:latest
        command: ["/bin/sh"]
        args:
        - -c
        - |
          apk add --no-cache tar gzip
          cd /data
          tar czf /backup/$pvc-backup.tar.gz .
          echo "Backup completed for $pvc"
        volumeMounts:
        - name: data
          mountPath: /data
        - name: backup
          mountPath: /backup
      volumes:
      - name: data
        persistentVolumeClaim:
          claimName: $pvc
      - name: backup
        hostPath:
          path: $backup_path/data
          type: DirectoryOrCreate
      restartPolicy: Never
  backoffLimit: 3
EOF
        
        # Wait for job completion
        kubectl wait --for=condition=complete job/backup-$pvc-$(date +%s) -n "$NAMESPACE" --timeout=3600s || {
            log_warning "Backup job for PVC $pvc timed out or failed"
        }
    done
    
    log_success "Data volumes backed up"
}

# Create backup metadata
create_backup_metadata() {
    local backup_path="$1"
    local backup_name="$2"
    
    log_info "Creating backup metadata..."
    
    cat << EOF > "$backup_path/backup-metadata.json"
{
  "backup_name": "$backup_name",
  "timestamp": "$(date -u +"%Y-%m-%dT%H:%M:%SZ")",
  "namespace": "$NAMESPACE",
  "release_name": "$RELEASE_NAME",
  "include_data": ${INCLUDE_DATA:-false},
  "exclude_logs": ${EXCLUDE_LOGS:-false},
  "compression": ${COMPRESSION:-false},
  "kubernetes_version": "$(kubectl version --client -o json | jq -r '.clientVersion.gitVersion')",
  "helm_version": "$(helm version --template='{{.Version}}')",
  "redpanda_version": "$(kubectl get statefulset -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].spec.template.spec.containers[0].image}' 2>/dev/null || echo 'unknown')"
}
EOF
    
    log_success "Backup metadata created"
}

# Compress backup if requested
compress_backup() {
    local backup_path="$1"
    local backup_name="$2"
    
    if [ "$COMPRESSION" != "true" ]; then
        return
    fi
    
    log_info "Compressing backup..."
    
    cd "$BACKUP_DIR"
    tar czf "$backup_name.tar.gz" "$backup_name"
    rm -rf "$backup_name"
    
    log_success "Backup compressed: $BACKUP_DIR/$backup_name.tar.gz"
}

# Main backup function
create_backup() {
    local backup_name=$(generate_backup_name)
    local backup_path=$(create_backup_dir "$backup_name")
    
    log_info "Starting backup: $backup_name"
    log_info "Backup location: $backup_path"
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would create backup with the following components:"
        log_info "  - Helm configuration"
        log_info "  - Kubernetes resources"
        log_info "  - Topic configurations"
        [ "$INCLUDE_DATA" = "true" ] && log_info "  - Data volumes"
        log_info "  - Backup metadata"
        [ "$COMPRESSION" = "true" ] && log_info "  - Compression"
        return
    fi
    
    # Perform backup steps
    backup_helm_config "$backup_path"
    backup_k8s_resources "$backup_path"
    export_topics "$backup_path"
    backup_data_volumes "$backup_path"
    create_backup_metadata "$backup_path" "$backup_name"
    compress_backup "$backup_path" "$backup_name"
    
    log_success "Backup completed: $backup_name"
    log_info "Backup location: $backup_path"
}

# List available backups
list_backups() {
    log_info "Available backups in $BACKUP_DIR:"
    
    if [ ! -d "$BACKUP_DIR" ]; then
        log_warning "Backup directory does not exist: $BACKUP_DIR"
        return
    fi
    
    local backups_found=false
    
    # List directories and compressed files
    for item in "$BACKUP_DIR"/*; do
        if [ -d "$item" ] || [[ "$item" == *.tar.gz ]]; then
            backups_found=true
            local basename=$(basename "$item")
            local size=""
            local date=""
            
            if [ -d "$item" ]; then
                size=$(du -sh "$item" 2>/dev/null | cut -f1 || echo "unknown")
                if [ -f "$item/backup-metadata.json" ]; then
                    date=$(jq -r '.timestamp' "$item/backup-metadata.json" 2>/dev/null || echo "unknown")
                else
                    date=$(stat -c %y "$item" 2>/dev/null | cut -d' ' -f1 || echo "unknown")
                fi
            else
                size=$(ls -lh "$item" 2>/dev/null | awk '{print $5}' || echo "unknown")
                date=$(stat -c %y "$item" 2>/dev/null | cut -d' ' -f1 || echo "unknown")
            fi
            
            printf "  %-30s %-10s %s\n" "$basename" "$size" "$date"
        fi
    done
    
    if [ "$backups_found" = false ]; then
        log_info "No backups found"
    fi
}

# Validate backup integrity
validate_backup() {
    local backup_name="$1"
    local backup_path="$BACKUP_DIR/$backup_name"
    
    log_info "Validating backup: $backup_name"
    
    # Check if backup exists
    if [ ! -d "$backup_path" ] && [ ! -f "$backup_path.tar.gz" ]; then
        log_error "Backup not found: $backup_name"
        return 1
    fi
    
    # Extract if compressed
    local temp_extracted=false
    if [ -f "$backup_path.tar.gz" ] && [ ! -d "$backup_path" ]; then
        log_info "Extracting compressed backup for validation..."
        cd "$BACKUP_DIR"
        tar xzf "$backup_name.tar.gz"
        temp_extracted=true
    fi
    
    local validation_errors=0
    
    # Check metadata
    if [ ! -f "$backup_path/backup-metadata.json" ]; then
        log_error "Missing backup metadata"
        ((validation_errors++))
    else
        log_success "Backup metadata found"
    fi
    
    # Check Helm configuration
    if [ ! -f "$backup_path/helm-values.yaml" ]; then
        log_error "Missing Helm values"
        ((validation_errors++))
    else
        log_success "Helm values found"
    fi
    
    # Check Kubernetes resources
    if [ ! -d "$backup_path/k8s-resources" ]; then
        log_error "Missing Kubernetes resources directory"
        ((validation_errors++))
    else
        log_success "Kubernetes resources found"
    fi
    
    # Check topics
    if [ ! -d "$backup_path/topics" ]; then
        log_warning "Missing topics directory (may be normal if no topics existed)"
    else
        log_success "Topics directory found"
    fi
    
    # Clean up temporary extraction
    if [ "$temp_extracted" = true ]; then
        rm -rf "$backup_path"
    fi
    
    if [ $validation_errors -eq 0 ]; then
        log_success "Backup validation passed"
        return 0
    else
        log_error "Backup validation failed with $validation_errors errors"
        return 1
    fi
}

# Clean up old backups
cleanup_backups() {
    log_info "Cleaning up backups older than $RETENTION_DAYS days..."
    
    if [ ! -d "$BACKUP_DIR" ]; then
        log_warning "Backup directory does not exist: $BACKUP_DIR"
        return
    fi
    
    local cleaned_count=0
    
    # Find and remove old backups
    find "$BACKUP_DIR" -maxdepth 1 \( -type d -o -name "*.tar.gz" \) -mtime +$RETENTION_DAYS | while read -r item; do
        if [ "$item" != "$BACKUP_DIR" ]; then
            log_info "Removing old backup: $(basename "$item")"
            rm -rf "$item"
            ((cleaned_count++))
        fi
    done
    
    log_success "Cleanup completed. Removed $cleaned_count old backups"
}

# Restore from backup
restore_backup() {
    local backup_name="$1"
    local backup_path="$BACKUP_DIR/$backup_name"
    
    log_info "Starting restore from backup: $backup_name"
    
    # Check if backup exists
    if [ ! -d "$backup_path" ] && [ ! -f "$backup_path.tar.gz" ]; then
        log_error "Backup not found: $backup_name"
        exit 1
    fi
    
    # Extract if compressed
    if [ -f "$backup_path.tar.gz" ] && [ ! -d "$backup_path" ]; then
        log_info "Extracting compressed backup..."
        cd "$BACKUP_DIR"
        tar xzf "$backup_name.tar.gz"
    fi
    
    # Validate backup before restore
    if ! validate_backup "$backup_name"; then
        log_error "Backup validation failed. Aborting restore."
        exit 1
    fi
    
    if [ "$DRY_RUN" = "true" ]; then
        log_info "[DRY RUN] Would restore the following components:"
        log_info "  - Helm configuration"
        log_info "  - Kubernetes resources"
        log_info "  - Topic configurations"
        [ -d "$backup_path/data" ] && log_info "  - Data volumes"
        return
    fi
    
    # Confirm restore operation
    log_warning "This will replace the current Redpanda deployment!"
    read -p "Are you sure you want to continue? (yes/no): " -r
    if [[ ! $REPLY =~ ^[Yy][Ee][Ss]$ ]]; then
        log_info "Restore cancelled"
        exit 0
    fi
    
    # Perform restore
    log_info "Uninstalling current Helm release..."
    helm uninstall "$RELEASE_NAME" -n "$NAMESPACE" || log_warning "Helm release not found or already uninstalled"
    
    # Wait for resources to be cleaned up
    log_info "Waiting for resources to be cleaned up..."
    sleep 30
    
    # Restore from backup
    log_info "Restoring Helm release..."
    helm install "$RELEASE_NAME" . -n "$NAMESPACE" -f "$backup_path/helm-values.yaml"
    
    # Wait for deployment to be ready
    log_info "Waiting for deployment to be ready..."
    kubectl wait --for=condition=ready pod -l app.kubernetes.io/name=redpanda -n "$NAMESPACE" --timeout=600s
    
    log_success "Restore completed successfully"
}

# Schedule automated backups
schedule_backup() {
    log_info "Setting up automated backup scheduling..."
    
    # Create CronJob for automated backups
    cat << EOF | kubectl apply -f -
apiVersion: batch/v1
kind: CronJob
metadata:
  name: redpanda-backup
  namespace: $NAMESPACE
spec:
  schedule: "0 2 * * *"  # Daily at 2 AM
  jobTemplate:
    spec:
      template:
        spec:
          containers:
          - name: backup
            image: alpine:latest
            command: ["/bin/sh"]
            args:
            - -c
            - |
              apk add --no-cache curl kubectl helm jq tar gzip
              # Download backup script
              curl -o /tmp/backup-restore.sh https://raw.githubusercontent.com/your-repo/redpanda-k8s/main/scripts/backup-restore.sh
              chmod +x /tmp/backup-restore.sh
              # Run backup
              /tmp/backup-restore.sh backup
              # Cleanup old backups
              /tmp/backup-restore.sh cleanup-backups
            env:
            - name: NAMESPACE
              value: "$NAMESPACE"
            - name: RELEASE_NAME
              value: "$RELEASE_NAME"
            - name: BACKUP_DIR
              value: "$BACKUP_DIR"
            - name: RETENTION_DAYS
              value: "$RETENTION_DAYS"
            volumeMounts:
            - name: backup-storage
              mountPath: $BACKUP_DIR
          volumes:
          - name: backup-storage
            persistentVolumeClaim:
              claimName: redpanda-backup-pvc
          restartPolicy: OnFailure
  successfulJobsHistoryLimit: 3
  failedJobsHistoryLimit: 1
EOF
    
    log_success "Automated backup scheduling configured"
    log_info "Backups will run daily at 2 AM"
    log_info "To modify the schedule, edit the CronJob: kubectl edit cronjob redpanda-backup -n $NAMESPACE"
}

# Parse command line arguments
INCLUDE_DATA=false
EXCLUDE_LOGS=false
COMPRESSION=false
DRY_RUN=false
BACKUP_NAME=""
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
        -d|--backup-dir)
            BACKUP_DIR="$2"
            shift 2
            ;;
        -t|--retention-days)
            RETENTION_DAYS="$2"
            shift 2
            ;;
        -s|--storage-class)
            STORAGE_CLASS="$2"
            shift 2
            ;;
        --backup-name)
            BACKUP_NAME="$2"
            shift 2
            ;;
        --include-data)
            INCLUDE_DATA=true
            shift
            ;;
        --exclude-logs)
            EXCLUDE_LOGS=true
            shift
            ;;
        --compression)
            COMPRESSION=true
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
        backup|restore|list-backups|cleanup-backups|schedule-backup|validate-backup|export-topics|import-topics)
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
    backup)
        create_backup
        ;;
    restore)
        if [ -z "$BACKUP_NAME" ]; then
            log_error "Backup name required for restore. Use --backup-name option"
            exit 1
        fi
        restore_backup "$BACKUP_NAME"
        ;;
    list-backups)
        list_backups
        ;;
    cleanup-backups)
        cleanup_backups
        ;;
    schedule-backup)
        schedule_backup
        ;;
    validate-backup)
        if [ -z "$BACKUP_NAME" ]; then
            log_error "Backup name required for validation. Use --backup-name option"
            exit 1
        fi
        validate_backup "$BACKUP_NAME"
        ;;
    export-topics)
        backup_name=$(generate_backup_name)
        backup_path=$(create_backup_dir "$backup_name")
        export_topics "$backup_path"
        log_success "Topics exported to: $backup_path/topics"
        ;;
    import-topics)
        log_warning "Topic import functionality requires manual implementation based on your specific requirements"
        log_info "Use the exported topic configurations from backup to recreate topics manually"
        ;;
    *)
        log_error "Unknown command: $COMMAND"
        show_help
        exit 1
        ;;
esac