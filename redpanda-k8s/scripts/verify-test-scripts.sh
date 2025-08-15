#!/bin/bash

# Verification script for Kafka compatibility test scripts
# This script verifies that all test scripts are properly created and executable

set -euo pipefail

# Configuration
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

# Test scripts to verify
TEST_SCRIPTS=(
    "kafka-compatibility-tests.sh"
    "test-producer.sh"
    "test-consumer.sh"
    "test-transactions.sh"
    "run-kafka-compatibility-tests.sh"
)

# Verify script exists and is executable
verify_script() {
    local script_name="$1"
    local script_path="$SCRIPT_DIR/$script_name"
    
    log_info "Verifying $script_name..."
    
    # Check if file exists
    if [ ! -f "$script_path" ]; then
        log_error "Script not found: $script_path"
        return 1
    fi
    
    # Check if file is executable
    if [ ! -x "$script_path" ]; then
        log_error "Script is not executable: $script_path"
        return 1
    fi
    
    # Check if script has proper shebang
    local first_line
    first_line=$(head -n 1 "$script_path")
    if [[ ! "$first_line" =~ ^#!/bin/bash ]]; then
        log_warning "Script may not have proper shebang: $script_path"
    fi
    
    # Try to run help command
    if "$script_path" --help >/dev/null 2>&1; then
        log_success "Script help command works: $script_name"
    else
        log_warning "Script help command failed: $script_name"
    fi
    
    log_success "Script verification passed: $script_name"
    return 0
}

# Verify syntax of scripts
verify_syntax() {
    local script_name="$1"
    local script_path="$SCRIPT_DIR/$script_name"
    
    log_info "Checking syntax for $script_name..."
    
    if bash -n "$script_path" 2>/dev/null; then
        log_success "Syntax check passed: $script_name"
        return 0
    else
        log_error "Syntax check failed: $script_name"
        return 1
    fi
}

# Main verification function
main() {
    log_info "Starting verification of Kafka compatibility test scripts..."
    echo
    
    local scripts_passed=0
    local scripts_failed=0
    
    # Verify each test script
    for script in "${TEST_SCRIPTS[@]}"; do
        echo "=== Verifying $script ==="
        
        if verify_script "$script" && verify_syntax "$script"; then
            ((scripts_passed++))
        else
            ((scripts_failed++))
        fi
        echo
    done
    
    # Verify redpanda-ops.sh integration
    log_info "Verifying redpanda-ops.sh integration..."
    local ops_script="$SCRIPT_DIR/redpanda-ops.sh"
    
    if [ -f "$ops_script" ]; then
        if grep -q "test-compatibility" "$ops_script" && \
           grep -q "test-producer" "$ops_script" && \
           grep -q "test-consumer" "$ops_script" && \
           grep -q "test-transactions" "$ops_script"; then
            log_success "redpanda-ops.sh integration verified"
        else
            log_error "redpanda-ops.sh integration incomplete"
            ((scripts_failed++))
        fi
    else
        log_error "redpanda-ops.sh not found"
        ((scripts_failed++))
    fi
    echo
    
    # Check README documentation
    log_info "Verifying README documentation..."
    local readme_file="$SCRIPT_DIR/README.md"
    
    if [ -f "$readme_file" ]; then
        if grep -q "kafka-compatibility-tests.sh" "$readme_file" && \
           grep -q "test-producer.sh" "$readme_file" && \
           grep -q "test-consumer.sh" "$readme_file" && \
           grep -q "test-transactions.sh" "$readme_file"; then
            log_success "README documentation verified"
        else
            log_warning "README documentation may be incomplete"
        fi
    else
        log_warning "README.md not found"
    fi
    echo
    
    # Summary
    local total_scripts=$((scripts_passed + scripts_failed))
    log_info "=== Verification Summary ==="
    log_info "Total Scripts: $total_scripts"
    log_success "Passed: $scripts_passed"
    if [ $scripts_failed -gt 0 ]; then
        log_error "Failed: $scripts_failed"
    else
        log_info "Failed: $scripts_failed"
    fi
    echo
    
    if [ $scripts_failed -eq 0 ]; then
        log_success "🎉 All Kafka compatibility test scripts verified successfully!"
        log_info "Scripts are ready for use"
        echo
        log_info "Usage examples:"
        log_info "  ./scripts/redpanda-ops.sh test-compatibility"
        log_info "  ./scripts/run-kafka-compatibility-tests.sh --parallel"
        log_info "  ./scripts/test-producer.sh --message-count 1000"
        exit 0
    else
        log_error "❌ Some script verifications failed"
        log_error "Please review the issues above"
        exit 1
    fi
}

# Run main function
main