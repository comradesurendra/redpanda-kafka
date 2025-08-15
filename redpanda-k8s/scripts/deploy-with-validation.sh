#!/bin/bash

# Enhanced Redpanda Deployment Orchestration Script
# This script provides comprehensive deployment automation with pre-flight checks,
# post-deployment validation, and automatic rollback capabilities

set -euo pipefail

# Configuration
NAMESPACE="${NAMESPACE:-redpanda}"
RELEASE_NAME="${RELEASE_NAME:-redpanda}"
CHART_PATH="${CHART_PATH:-./}"
VALUES_FILE="${VALUES_FILE:-values.yaml}"
TIMEOUT="${TIMEOUT:-600s}"
DRY_RUN="${DRY_RUN:-false}"
AUTO_ROLLBACK="${AUTO_ROLLBACK:-true}"
SKIP_VALIDATION="${SKIP_VALIDATION:-false}"
VALIDATION_TIMEOUT="${VALIDATION_TIMEOUT:-300}"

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

# Create deployment report
create_deployment_report() {
    local status="$1"
    local report_file="/tmp/redpanda-deployment-report-$(date +%Y%m%d-%H%M%S).txt"
    
    {
        echo "Redpanda Deployment Report"
        echo "=========================="
        echo "Generated: $(date)"
        echo "Status: $status"
        echo "Namespace: $NAMESPACE"
        echo "Release: $RELEASE_NAME"
        echo "Chart Path: $CHART_PATH"
        echo "Values File: $VALUES_FILE"
        echo ""
        
        if [ "$status" = "SUCCESS" ]; then
            echo "Deployment completed successfully!"
            echo ""
            
            echo "Helm Release Status:"
            helm status "$RELEASE_NAME" -n "$NAMESPACE" 2>/dev/null || echo "Failed to get Helm status"
            echo ""
            
            echo "Pod Status:"
            kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide 2>/dev/null || echo "Failed to get pod status"
            echo ""
            
            echo "Service Status:"
            kubectl get services -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o wide 2>/dev/null || echo "Failed to get service status"
            echo ""
            
            echo "PVC Status:"
            kubectl get pvc -n "$NAMESPACE" -o wide 2>/dev/null || echo "Failed to get PVC status"
            echo ""
        else
            echo "Deployment failed or encountered issues!"
            echo ""
            
            echo "Recent Events:"
            kubectl get events -n "$NAMESPACE" --sort-by='.lastTimestamp' | tail -20 2>/dev/null || echo "Failed to get events"
            echo ""
            
            echo "Pod Logs (if available):"
            local pod_name
            pod_name=$(kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
            if [ -n "$pod_name" ]; then
                kubectl logs -n "$NAMESPACE" "$pod_name" --tail=50 2>/dev/null || echo "Failed to get pod logs"
            else
                echo "No pods found"
            fi
        fi
        
        echo ""
        echo "Next Steps:"
        if [ "$status" = "SUCCESS" ]; then
            echo "1. Verify deployment: $CHART_PATH/scripts/health-check.sh -n $NAMESPACE -r $RELEASE_NAME"
            echo "2. Run end-to-end tests: $CHART_PATH/scripts/e2e-validation.sh -n $NAMESPACE"
            echo "3. Monitor cluster: kubectl get pods -n $NAMESPACE -w"
        else
            echo "1. Check the error messages above"
            echo "2. Review cluster resources: kubectl describe nodes"
            echo "3. Check events: kubectl get events -n $NAMESPACE"
            echo "4. Consider rollback: $CHART_PATH/scripts/rollback.sh --namespace $NAMESPACE --release $RELEASE_NAME --interactive"
        fi
        
    } > "$report_file"
    
    log_info "Deployment report generated: $report_file"
    echo "$report_file"
}

# Run comprehensive pre-flight checks
run_preflight_checks() {
    log_info "Running comprehensive pre-flight checks..."
    
    local preflight_passed=true
    
    # Check if deployment script exists and run it in validation mode
    local deploy_script="$CHART_PATH/scripts/deploy.sh"
    if [ -f "$deploy_script" ]; then
        log_info "Running deployment pre-flight checks..."
        
        # Set environment variables for the deployment script
        export NAMESPACE="$NAMESPACE"
        export RELEASE_NAME="$RELEASE_NAME"
        export CHART_PATH="$CHART_PATH"
        export VALUES_FILE="$VALUES_FILE"
        export DRY_RUN="true"
        
        if "$deploy_script" --dry-run; then
            log_success "Deployment pre-flight checks passed"
        else
            log_error "Deployment pre-flight checks failed"
            preflight_passed=false
        fi
        
        # Reset dry run
        export DRY_RUN="$DRY_RUN"
    else
        log_error "Deployment script not found at $deploy_script"
        preflight_passed=false
    fi
    
    # Run resource validation
    local validation_script="$CHART_PATH/scripts/validate-resources.sh"
    if [ -f "$validation_script" ] && [ "$SKIP_VALIDATION" != "true" ]; then
        log_info "Running resource validation..."
        if "$validation_script" --namespace "$NAMESPACE"; then
            log_success "Resource validation passed"
        else
            log_error "Resource validation failed"
            preflight_passed=false
        fi
    else
        if [ "$SKIP_VALIDATION" = "true" ]; then
            log_warning "Resource validation skipped"
        else
            log_warning "Resource validation script not found"
        fi
    fi
    
    if [ "$preflight_passed" = true ]; then
        log_success "All pre-flight checks passed"
        return 0
    else
        log_error "Pre-flight checks failed"
        return 1
    fi
}

# Execute deployment
execute_deployment() {
    log_info "Executing Redpanda deployment..."
    
    local deploy_script="$CHART_PATH/scripts/deploy.sh"
    if [ -f "$deploy_script" ]; then
        # Set environment variables for the deployment script
        export NAMESPACE="$NAMESPACE"
        export RELEASE_NAME="$RELEASE_NAME"
        export CHART_PATH="$CHART_PATH"
        export VALUES_FILE="$VALUES_FILE"
        export TIMEOUT="$TIMEOUT"
        export DRY_RUN="$DRY_RUN"
        export AUTO_ROLLBACK="$AUTO_ROLLBACK"
        
        local deploy_args=()
        if [ "$DRY_RUN" = "true" ]; then
            deploy_args+=("--dry-run")
        fi
        if [ "$AUTO_ROLLBACK" = "true" ]; then
            deploy_args+=("--auto-rollback")
        fi
        
        if "$deploy_script" "${deploy_args[@]}"; then
            log_success "Deployment executed successfully"
            return 0
        else
            log_error "Deployment execution failed"
            return 1
        fi
    else
        log_error "Deployment script not found at $deploy_script"
        return 1
    fi
}

# Run comprehensive post-deployment validation
run_postdeployment_validation() {
    if [ "$DRY_RUN" = "true" ]; then
        log_info "Skipping post-deployment validation in dry-run mode"
        return 0
    fi
    
    log_info "Running comprehensive post-deployment validation..."
    
    local validation_passed=true
    
    # Run health check
    local health_script="$CHART_PATH/scripts/health-check.sh"
    if [ -f "$health_script" ]; then
        log_info "Running health check validation..."
        if "$health_script" --namespace "$NAMESPACE" --release "$RELEASE_NAME" --timeout "$VALIDATION_TIMEOUT"; then
            log_success "Health check validation passed"
        else
            log_error "Health check validation failed"
            validation_passed=false
        fi
    else
        log_warning "Health check script not found"
    fi
    
    # Run end-to-end validation
    local e2e_script="$CHART_PATH/scripts/e2e-validation.sh"
    if [ -f "$e2e_script" ]; then
        log_info "Running end-to-end validation..."
        if "$e2e_script" --namespace "$NAMESPACE" --timeout "$VALIDATION_TIMEOUT"; then
            log_success "End-to-end validation passed"
        else
            log_error "End-to-end validation failed"
            validation_passed=false
        fi
    else
        log_warning "End-to-end validation script not found"
    fi
    
    # Run Kafka compatibility tests
    local kafka_test_script="$CHART_PATH/scripts/kafka-compatibility-tests.sh"
    if [ -f "$kafka_test_script" ]; then
        log_info "Running Kafka compatibility tests..."
        if "$kafka_test_script" --namespace "$NAMESPACE"; then
            log_success "Kafka compatibility tests passed"
        else
            log_error "Kafka compatibility tests failed"
            validation_passed=false
        fi
    else
        log_warning "Kafka compatibility test script not found"
    fi
    
    if [ "$validation_passed" = true ]; then
        log_success "All post-deployment validations passed"
        return 0
    else
        log_error "Post-deployment validation failed"
        
        # Trigger rollback if enabled
        if [ "$AUTO_ROLLBACK" = "true" ]; then
            log_warning "Auto-rollback is enabled, attempting rollback due to validation failure..."
            local rollback_script="$CHART_PATH/scripts/rollback.sh"
            if [ -f "$rollback_script" ]; then
                "$rollback_script" --namespace "$NAMESPACE" --release "$RELEASE_NAME" --check --auto-rollback
            fi
        fi
        
        return 1
    fi
}

# Main orchestration function
main() {
    log_info "Starting Enhanced Redpanda Deployment Orchestration"
    log_info "=================================================="
    log_info "Configuration:"
    log_info "  Namespace: $NAMESPACE"
    log_info "  Release Name: $RELEASE_NAME"
    log_info "  Chart Path: $CHART_PATH"
    log_info "  Values File: $VALUES_FILE"
    log_info "  Timeout: $TIMEOUT"
    log_info "  Dry Run: $DRY_RUN"
    log_info "  Auto Rollback: $AUTO_ROLLBACK"
    log_info "  Skip Validation: $SKIP_VALIDATION"
    log_info "  Validation Timeout: ${VALIDATION_TIMEOUT}s"
    echo
    
    local deployment_status="FAILED"
    local report_file=""
    
    # Phase 1: Pre-flight checks
    log_info "Phase 1: Pre-flight Checks"
    log_info "=========================="
    if run_preflight_checks; then
        log_success "Pre-flight checks completed successfully"
    else
        log_error "Pre-flight checks failed, aborting deployment"
        report_file=$(create_deployment_report "PREFLIGHT_FAILED")
        exit 1
    fi
    echo
    
    # Phase 2: Deployment execution
    log_info "Phase 2: Deployment Execution"
    log_info "============================="
    if execute_deployment; then
        log_success "Deployment execution completed successfully"
    else
        log_error "Deployment execution failed"
        report_file=$(create_deployment_report "DEPLOYMENT_FAILED")
        exit 1
    fi
    echo
    
    # Phase 3: Post-deployment validation
    log_info "Phase 3: Post-deployment Validation"
    log_info "==================================="
    if run_postdeployment_validation; then
        log_success "Post-deployment validation completed successfully"
        deployment_status="SUCCESS"
    else
        log_error "Post-deployment validation failed"
        report_file=$(create_deployment_report "VALIDATION_FAILED")
        exit 1
    fi
    echo
    
    # Generate final report
    report_file=$(create_deployment_report "$deployment_status")
    
    if [ "$deployment_status" = "SUCCESS" ]; then
        log_success "Redpanda deployment orchestration completed successfully!"
        log_info "Deployment report: $report_file"
        
        if [ "$DRY_RUN" != "true" ]; then
            echo
            log_info "Quick status check:"
            kubectl get pods -n "$NAMESPACE" -l app.kubernetes.io/name=redpanda
            echo
            log_info "Next steps:"
            log_info "1. Monitor the deployment: kubectl get pods -n $NAMESPACE -w"
            log_info "2. Access Redpanda: kubectl port-forward -n $NAMESPACE svc/redpanda 9092:9092"
            log_info "3. Run additional tests: $CHART_PATH/scripts/kafka-compatibility-tests.sh -n $NAMESPACE"
        fi
    else
        log_error "Deployment orchestration failed"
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
        -c|--chart)
            CHART_PATH="$2"
            shift 2
            ;;
        -f|--values)
            VALUES_FILE="$2"
            shift 2
            ;;
        -t|--timeout)
            TIMEOUT="$2"
            shift 2
            ;;
        --validation-timeout)
            VALIDATION_TIMEOUT="$2"
            shift 2
            ;;
        --dry-run)
            DRY_RUN="true"
            shift
            ;;
        --auto-rollback)
            AUTO_ROLLBACK="true"
            shift
            ;;
        --no-auto-rollback)
            AUTO_ROLLBACK="false"
            shift
            ;;
        --skip-validation)
            SKIP_VALIDATION="true"
            shift
            ;;
        -h|--help)
            echo "Usage: $0 [OPTIONS]"
            echo ""
            echo "Enhanced Redpanda Deployment Orchestration Script"
            echo "This script provides comprehensive deployment automation with:"
            echo "- Pre-flight resource and configuration validation"
            echo "- Automated deployment with rollback capabilities"
            echo "- Post-deployment health and compatibility verification"
            echo ""
            echo "Options:"
            echo "  -n, --namespace NAMESPACE        Kubernetes namespace (default: redpanda)"
            echo "  -r, --release RELEASE            Helm release name (default: redpanda)"
            echo "  -c, --chart CHART                Path to Helm chart (default: ./)"
            echo "  -f, --values VALUES              Values file name (default: values.yaml)"
            echo "  -t, --timeout TIMEOUT            Deployment timeout (default: 600s)"
            echo "      --validation-timeout TIME    Validation timeout in seconds (default: 300)"
            echo "      --dry-run                     Run in dry-run mode"
            echo "      --auto-rollback               Enable automatic rollback on failure (default: true)"
            echo "      --no-auto-rollback            Disable automatic rollback"
            echo "      --skip-validation             Skip resource validation checks"
            echo "  -h, --help                       Show this help message"
            echo ""
            echo "Examples:"
            echo "  $0                                           # Deploy with defaults"
            echo "  $0 --dry-run                                 # Validate without deploying"
            echo "  $0 -n my-namespace -f values-production.yaml # Deploy to custom namespace"
            echo "  $0 --no-auto-rollback                       # Deploy without auto-rollback"
            exit 0
            ;;
        *)
            log_error "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Check if required tools are available
missing_tools=()
if ! command -v kubectl &> /dev/null; then
    missing_tools+=("kubectl")
fi
if ! command -v helm &> /dev/null; then
    missing_tools+=("helm")
fi
if ! command -v jq &> /dev/null; then
    missing_tools+=("jq")
fi

if [ ${#missing_tools[@]} -ne 0 ]; then
    log_error "Missing required tools: ${missing_tools[*]}"
    log_error "Please install the missing tools and try again"
    exit 1
fi

# Run main function
main