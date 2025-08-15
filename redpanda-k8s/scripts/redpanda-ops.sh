#!/bin/bash

# Redpanda Operations Master Script
# This script orchestrates deployment, validation, health checks, and rollback operations

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHART_PATH="${CHART_PATH:-./}"
VALUES_FILE="${VALUES_FILE:-values.yaml}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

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

# Check if script files exist
check_script_files() {
    local scripts=(
        "deploy.sh"
        "validate-resources.sh"
        "health-check.sh"
        "rollback.sh"
        "run-kafka-compatibility-tests.sh"
        "kafka-compatibility-tests.sh"
        "test-producer.sh"
        "test-consumer.sh"
        "test-transactions.sh"
    )
    
    for script in "${scripts[@]}"; do
        if [ ! -f "$SCRIPT_DIR/$script" ]; then
            log_error "Required script not found: $SCRIPT_DIR/$script"
            return 1
        fi
        
        if [ ! -x "$SCRIPT_DIR/$script" ]; then
            log_info "Making script executable: $script"
            chmod +x "$SCRIPT_DIR/$script"
        fi
    done
    
    log_success "All required scripts are available"
    return 0
}

# Validate resources before deployment
validate_resources() {
    log_info "Running resource validation..."
    
    if "$SCRIPT_DIR/validate-resources.sh" -n "$NAMESPACE"; then
        log_success "Resource validation passed"
        return 0
    else
        log_error "Resource validation failed"
        return 1
    fi
}

# Deploy Redpanda
deploy() {
    log_info "Deploying Redpanda..."
    
    local deploy_args=(
        "-n" "$NAMESPACE"
        "-r" "$RELEASE_NAME"
        "-c" "$CHART_PATH"
        "-f" "$VALUES_FILE"
    )
    
    # Add dry-run if specified
    if [ "${DRY_RUN:-false}" = "true" ]; then
        deploy_args+=("--dry-run")
    fi
    
    if "$SCRIPT_DIR/deploy.sh" "${deploy_args[@]}"; then
        log_success "Deployment completed"
        return 0
    else
        log_error "Deployment failed"
        return 1
    fi
}

# Run health checks
health_check() {
    log_info "Running health checks..."
    
    if "$SCRIPT_DIR/health-check.sh" -n "$NAMESPACE" -r "$RELEASE_NAME"; then
        log_success "Health checks passed"
        return 0
    else
        log_error "Health checks failed"
        return 1
    fi
}

# Full deployment with validation and health checks
full_deploy() {
    log_info "Starting full deployment process..."
    
    # Step 1: Validate resources
    if ! validate_resources; then
        log_error "Pre-deployment validation failed"
        return 1
    fi
    
    # Step 2: Deploy
    if ! deploy; then
        log_error "Deployment failed"
        
        # Check if we should attempt rollback
        if [ "${AUTO_ROLLBACK:-false}" = "true" ]; then
            log_info "Attempting automatic rollback..."
            "$SCRIPT_DIR/rollback.sh" --check --auto-rollback -n "$NAMESPACE" -r "$RELEASE_NAME"
        fi
        
        return 1
    fi
    
    # Step 3: Health check (only if not dry-run)
    if [ "${DRY_RUN:-false}" != "true" ]; then
        if ! health_check; then
            log_error "Post-deployment health checks failed"
            
            # Check if we should attempt rollback
            if [ "${AUTO_ROLLBACK:-false}" = "true" ]; then
                log_info "Attempting automatic rollback due to health check failure..."
                "$SCRIPT_DIR/rollback.sh" --auto -n "$NAMESPACE" -r "$RELEASE_NAME"
            fi
            
            return 1
        fi
    fi
    
    log_success "Full deployment completed successfully!"
    return 0
}

# Upgrade with safety checks
upgrade() {
    log_info "Starting upgrade process..."
    
    # Check current deployment health before upgrade
    log_info "Checking current deployment health..."
    if ! "$SCRIPT_DIR/health-check.sh" -n "$NAMESPACE" -r "$RELEASE_NAME" &> /dev/null; then
        log_warning "Current deployment is not healthy"
        read -p "Do you want to continue with the upgrade? (yes/no): " continue_upgrade
        
        if [ "$continue_upgrade" != "yes" ]; then
            log_info "Upgrade cancelled by user"
            return 0
        fi
    fi
    
    # Perform upgrade (same as deploy for Helm)
    if ! deploy; then
        log_error "Upgrade failed"
        
        # Attempt rollback if enabled
        if [ "${AUTO_ROLLBACK:-false}" = "true" ]; then
            log_info "Attempting automatic rollback..."
            "$SCRIPT_DIR/rollback.sh" --auto -n "$NAMESPACE" -r "$RELEASE_NAME"
        fi
        
        return 1
    fi
    
    # Post-upgrade health check
    if [ "${DRY_RUN:-false}" != "true" ]; then
        if ! health_check; then
            log_error "Post-upgrade health checks failed"
            
            # Attempt rollback if enabled
            if [ "${AUTO_ROLLBACK:-false}" = "true" ]; then
                log_info "Attempting automatic rollback due to health check failure..."
                "$SCRIPT_DIR/rollback.sh" --auto -n "$NAMESPACE" -r "$RELEASE_NAME"
            fi
            
            return 1
        fi
    fi
    
    log_success "Upgrade completed successfully!"
    return 0
}

# Show status
status() {
    log_info "Showing Redpanda deployment status..."
    "$SCRIPT_DIR/rollback.sh" --status -n "$NAMESPACE" -r "$RELEASE_NAME"
}

# Show help
show_help() {
    cat << EOF
Redpanda Operations Script

Usage: $0 [OPTIONS] COMMAND

Commands:
  deploy              Deploy Redpanda with pre-flight checks
  upgrade             Upgrade Redpanda with safety checks
  validate            Validate cluster resources only
  health-check        Run health checks only
  status              Show deployment status
  rollback            Interactive rollback
  auto-rollback       Automatic rollback to last successful revision
  full-deploy         Full deployment with validation and health checks
  test-compatibility  Run Kafka 4.x compatibility tests
  test-producer       Run producer validation tests
  test-consumer       Run consumer validation tests
  test-transactions   Run transaction and idempotent producer tests

Options:
  -n, --namespace NAMESPACE    Kubernetes namespace (default: redpanda)
  -r, --release RELEASE        Helm release name (default: redpanda)
  -c, --chart CHART            Path to Helm chart (default: ./)
  -f, --values VALUES          Values file name (default: values.yaml)
      --dry-run                Run in dry-run mode
      --auto-rollback          Enable automatic rollback on failure
  -h, --help                   Show this help message

Examples:
  $0 full-deploy                           # Full deployment with all checks
  $0 deploy --dry-run                      # Test deployment without applying
  $0 upgrade --auto-rollback               # Upgrade with automatic rollback
  $0 validate                              # Check cluster resources only
  $0 health-check                          # Run health checks only
  $0 status                                # Show current status
  $0 rollback                              # Interactive rollback
  $0 auto-rollback                         # Automatic rollback
  $0 test-compatibility                    # Run all Kafka 4.x compatibility tests
  $0 test-producer                         # Run producer validation tests
  $0 test-consumer                         # Run consumer validation tests
  $0 test-transactions                     # Run transaction tests

Environment Variables:
  NAMESPACE           Kubernetes namespace
  RELEASE_NAME        Helm release name
  CHART_PATH          Path to Helm chart
  VALUES_FILE         Values file name
  DRY_RUN             Set to 'true' for dry-run mode
  AUTO_ROLLBACK       Set to 'true' to enable automatic rollback
EOF
}

# Main function
main() {
    local command="${1:-}"
    
    if [ -z "$command" ]; then
        log_error "No command specified"
        show_help
        exit 1
    fi
    
    # Check script files
    if ! check_script_files; then
        exit 1
    fi
    
    case "$command" in
        deploy)
            deploy
            ;;
        upgrade)
            upgrade
            ;;
        validate)
            validate_resources
            ;;
        health-check)
            health_check
            ;;
        status)
            status
            ;;
        rollback)
            "$SCRIPT_DIR/rollback.sh" --interactive -n "$NAMESPACE" -r "$RELEASE_NAME"
            ;;
        auto-rollback)
            "$SCRIPT_DIR/rollback.sh" --auto -n "$NAMESPACE" -r "$RELEASE_NAME"
            ;;
        full-deploy)
            full_deploy
            ;;
        test-compatibility)
            "$SCRIPT_DIR/run-kafka-compatibility-tests.sh" -n "$NAMESPACE" -r "$RELEASE_NAME"
            ;;
        test-producer)
            "$SCRIPT_DIR/test-producer.sh" -n "$NAMESPACE" -r "$RELEASE_NAME"
            ;;
        test-consumer)
            "$SCRIPT_DIR/test-consumer.sh" -n "$NAMESPACE" -r "$RELEASE_NAME"
            ;;
        test-transactions)
            "$SCRIPT_DIR/test-transactions.sh" -n "$NAMESPACE" -r "$RELEASE_NAME"
            ;;
        help|--help|-h)
            show_help
            ;;
        *)
            log_error "Unknown command: $command"
            show_help
            exit 1
            ;;
    esac
}

# Parse arguments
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
        --dry-run)
            export DRY_RUN="true"
            shift
            ;;
        --auto-rollback)
            export AUTO_ROLLBACK="true"
            shift
            ;;
        -h|--help)
            show_help
            exit 0
            ;;
        -*)
            log_error "Unknown option: $1"
            exit 1
            ;;
        *)
            # This is the command
            main "$@"
            exit $?
            ;;
    esac
done

# If we get here, no command was provided
log_error "No command specified"
show_help
exit 1