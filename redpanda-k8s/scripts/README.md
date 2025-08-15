# Redpanda Deployment Automation Scripts

This directory contains automation scripts for deploying, managing, and maintaining Redpanda on Kubernetes.

## Scripts Overview

### 1. `automated-deployment.sh` - Comprehensive Deployment Automation
The most advanced deployment script providing complete lifecycle management with full automation, validation, and rollback capabilities.

**Features:**
- Comprehensive pre-flight validation (prerequisites, resources, configuration)
- Automated backup of existing deployments
- Real-time deployment monitoring with progress tracking
- Post-deployment health verification and compatibility testing
- Automatic rollback on failures with configurable policies
- Detailed logging and comprehensive reporting (JSON + human-readable)
- Resource constraint handling with configuration suggestions
- Kafka 4.x compatibility validation
- Full integration with all validation and testing scripts

**Usage:**
```bash
./scripts/automated-deployment.sh [OPTIONS]
```

**Key Options:**
- `-n, --namespace` - Kubernetes namespace (default: redpanda)
- `-r, --release` - Helm release name (default: redpanda)
- `-f, --values` - Values file name (default: values.yaml)
- `--dry-run` - Validate without deploying
- `--auto-rollback` - Enable automatic rollback on failure (default: true)
- `--no-auto-rollback` - Disable automatic rollback
- `--skip-preflight` - Skip pre-flight validation checks
- `--skip-postflight` - Skip post-flight validation checks
- `--no-monitoring` - Disable deployment progress monitoring
- `--no-backup` - Disable backup of existing deployment
- `--log-level DEBUG` - Enable debug logging

**Examples:**
```bash
# Complete automated deployment with all safety features
./scripts/automated-deployment.sh

# Validate deployment without applying changes
./scripts/automated-deployment.sh --dry-run

# Deploy to production with custom values
./scripts/automated-deployment.sh -n production -f values-production.yaml

# Deploy without safety features (not recommended)
./scripts/automated-deployment.sh --no-auto-rollback --skip-preflight

# Debug deployment issues
./scripts/automated-deployment.sh --log-level DEBUG
```

### 2. `deploy-with-validation.sh` - Enhanced Deployment Orchestration
Advanced deployment orchestration script that integrates pre-flight checks, deployment execution, and post-deployment validation.

**Features:**
- Three-phase deployment process (pre-flight, deployment, post-deployment)
- Comprehensive resource validation with constraint handling
- Integration with health-check, e2e-validation, and compatibility testing
- Automatic rollback on validation failures
- Detailed deployment reporting
- Configurable validation timeouts

**Usage:**
```bash
./scripts/deploy-with-validation.sh [OPTIONS]
```

**Options:**
- `--validation-timeout TIME` - Validation timeout in seconds (default: 300)
- `--skip-validation` - Skip resource validation checks
- All standard deployment options from deploy.sh

**Examples:**
```bash
# Deploy with comprehensive validation
./scripts/deploy-with-validation.sh

# Deploy with extended validation timeout
./scripts/deploy-with-validation.sh --validation-timeout 600

# Deploy skipping resource validation
./scripts/deploy-with-validation.sh --skip-validation
```

### 3. `redpanda-ops.sh` - Master Operations Script
The main orchestration script that provides a unified interface for all Redpanda operations.

**Usage:**
```bash
./scripts/redpanda-ops.sh [OPTIONS] COMMAND
```

**Commands:**
- `full-deploy` - Complete deployment with validation and health checks
- `deploy` - Deploy Redpanda with pre-flight checks
- `upgrade` - Upgrade Redpanda with safety checks
- `validate` - Validate cluster resources only
- `health-check` - Run health checks only
- `status` - Show deployment status
- `rollback` - Interactive rollback
- `auto-rollback` - Automatic rollback to last successful revision

**Examples:**
```bash
# Full deployment with all checks
./scripts/redpanda-ops.sh full-deploy

# Test deployment without applying changes
./scripts/redpanda-ops.sh deploy --dry-run

# Upgrade with automatic rollback on failure
./scripts/redpanda-ops.sh upgrade --auto-rollback

# Check cluster resources
./scripts/redpanda-ops.sh validate

# Run health checks
./scripts/redpanda-ops.sh health-check

# Show current status
./scripts/redpanda-ops.sh status

# Interactive rollback
./scripts/redpanda-ops.sh rollback
```

### 4. `deploy.sh` - Enhanced Deployment Script
Enhanced deployment script with comprehensive pre-flight checks, resource constraint handling, and automatic rollback capabilities.

**Features:**
- Prerequisites validation (kubectl, helm, jq)
- Kubernetes cluster connectivity check
- Advanced resource availability validation with constraint handling
- Storage class verification
- Helm chart validation
- Namespace creation
- Deployment with timeout and wait conditions
- Post-deployment health verification integration
- Automatic rollback on deployment failures
- Resource constraint detection with configuration suggestions

**Usage:**
```bash
./scripts/deploy.sh [OPTIONS]
```

**Options:**
- `-n, --namespace` - Kubernetes namespace (default: redpanda)
- `-r, --release` - Helm release name (default: redpanda)
- `-c, --chart` - Path to Helm chart (default: ./)
- `-f, --values` - Values file name (default: values.yaml)
- `-t, --timeout` - Deployment timeout (default: 600s)
- `--dry-run` - Run in dry-run mode
- `--auto-rollback` - Enable automatic rollback on failure

**Enhanced Features:**
- **Resource Constraint Handling**: Automatically detects resource constraints and suggests configuration adjustments
- **Post-deployment Validation**: Integrates with health-check.sh for automatic verification
- **Rollback Integration**: Automatically triggers rollback on deployment or health check failures

### 5. `validate-resources.sh` - Resource Validation Script
Validates that the Kubernetes cluster has sufficient resources for Redpanda deployment.

**Features:**
- Node resource calculation (CPU, memory)
- Storage class availability check
- Persistent volume verification
- Current resource usage analysis
- Schedulable node validation

**Usage:**
```bash
./scripts/validate-resources.sh [OPTIONS]
```

**Options:**
- `-n, --namespace` - Kubernetes namespace (default: redpanda)
- `-r, --replicas` - Number of Redpanda replicas (default: 3)
- `--cpu-request` - CPU request per replica (default: 1000m)
- `--memory-request` - Memory request per replica (default: 2Gi)
- `--storage-request` - Storage request per replica (default: 100Gi)

### 6. `health-check.sh` - Post-Deployment Health Verification
Comprehensive health verification after deployment.

**Features:**
- Pod readiness and health verification
- Service connectivity testing
- Persistent volume status check
- Redpanda connectivity testing
- Basic Kafka operations testing (produce/consume)
- Monitoring endpoint verification
- Health report generation

**Usage:**
```bash
./scripts/health-check.sh [OPTIONS]
```

**Options:**
- `-n, --namespace` - Kubernetes namespace (default: redpanda)
- `-r, --release` - Helm release name (default: redpanda)
- `-t, --timeout` - Timeout in seconds (default: 300)
- `-i, --interval` - Check interval in seconds (default: 10)

### 7. `rollback.sh` - Rollback Automation
Handles rollback operations for failed deployments.

**Features:**
- Release history management
- Automatic rollback to last successful revision
- Interactive rollback with revision selection
- Deployment health checking
- State backup before rollback
- Post-rollback verification

**Usage:**
```bash
./scripts/rollback.sh [OPTIONS] [COMMAND]
```

**Commands:**
- `--status` - Show current deployment status
- `--history` - Show release history
- `--interactive` - Interactive rollback mode
- `--auto` - Automatic rollback to last successful revision
- `--check` - Check deployment and rollback if needed

**Options:**
- `-n, --namespace` - Kubernetes namespace (default: redpanda)
- `-r, --release` - Helm release name (default: redpanda)
- `--rollback-timeout` - Rollback timeout (default: 600s)
- `--health-timeout` - Health check timeout (default: 300)
- `--auto-rollback` - Enable automatic rollback for --check command

## Prerequisites

Before using these scripts, ensure you have the following tools installed:

1. **kubectl** - Kubernetes command-line tool
2. **helm** - Helm package manager
3. **jq** - JSON processor for parsing API responses
4. **bc** - Basic calculator (for floating-point calculations)

### Installation Commands

**macOS (using Homebrew):**
```bash
brew install kubectl helm jq bc
```

**Ubuntu/Debian:**
```bash
sudo apt-get update
sudo apt-get install kubectl helm jq bc
```

**CentOS/RHEL:**
```bash
sudo yum install kubectl helm jq bc
```

## Configuration

### Environment Variables

You can configure the scripts using environment variables:

```bash
export NAMESPACE="redpanda"
export RELEASE_NAME="redpanda"
export CHART_PATH="./"
export VALUES_FILE="values.yaml"
export DRY_RUN="false"
export AUTO_ROLLBACK="false"
```

### Values File Configuration

Ensure your `values.yaml` file is properly configured for your environment. Key settings include:

- Resource requests and limits
- Storage configuration
- Monitoring settings
- Security settings
- Network policies

## Common Workflows

### Recommended: Automated Deployment (Easiest)
```bash
# Complete automated deployment with all safety features
./scripts/automated-deployment.sh

# Validate deployment configuration without applying changes
./scripts/automated-deployment.sh --dry-run

# Deploy to production environment
./scripts/automated-deployment.sh -n production -f values-production.yaml
```

### Alternative: Step-by-Step Deployment
```bash
# 1. Validate cluster resources
./scripts/validate-resources.sh

# 2. Deploy with enhanced validation
./scripts/deploy-with-validation.sh

# 3. Run additional compatibility tests
./scripts/kafka-compatibility-tests.sh
```

### Legacy: Manual Deployment Process
```bash
# 1. Validate cluster resources
./scripts/redpanda-ops.sh validate

# 2. Deploy with full validation and health checks
./scripts/redpanda-ops.sh full-deploy

# 3. Check status
./scripts/redpanda-ops.sh status
```

### Upgrade Deployment
```bash
# 1. Update values.yaml or chart

# 2. Upgrade with automatic rollback on failure
./scripts/redpanda-ops.sh upgrade --auto-rollback

# 3. Verify health
./scripts/redpanda-ops.sh health-check
```

### Troubleshooting Failed Deployment
```bash
# 1. Check current status
./scripts/redpanda-ops.sh status

# 2. View rollback history
./scripts/rollback.sh --history

# 3. Rollback to last successful version
./scripts/redpanda-ops.sh auto-rollback

# 4. Or use interactive rollback
./scripts/redpanda-ops.sh rollback
```

### Testing and Validation
```bash
# Test deployment without applying changes
./scripts/redpanda-ops.sh deploy --dry-run

# Validate resources only
./scripts/redpanda-ops.sh validate

# Run health checks on existing deployment
./scripts/redpanda-ops.sh health-check
```

## Error Handling

The scripts include comprehensive error handling:

- **Pre-flight Checks**: Validate prerequisites and cluster state
- **Resource Validation**: Ensure sufficient cluster resources
- **Timeout Handling**: Configurable timeouts for all operations
- **Automatic Rollback**: Optional automatic rollback on failures
- **Health Verification**: Post-deployment health validation
- **Backup Creation**: State backup before rollback operations

## Logging and Monitoring

All scripts provide colored, structured logging:
- **INFO** (Blue): General information
- **SUCCESS** (Green): Successful operations
- **WARNING** (Yellow): Non-critical issues
- **ERROR** (Red): Critical failures

Health check script generates detailed reports saved to `/tmp/redpanda-health-report-*.txt`.

## Security Considerations

- Scripts validate cluster connectivity before operations
- Backup creation before destructive operations
- Timeout protection against hanging operations
- Resource validation to prevent cluster overload
- Dry-run mode for testing changes safely

## Kafka 4.x Compatibility Testing

### 6. `run-kafka-compatibility-tests.sh` - Master Test Runner
Orchestrates comprehensive Kafka 4.x compatibility validation tests.

**Features:**
- Runs all compatibility test suites
- Sequential or parallel execution modes
- Selective test execution
- Comprehensive reporting
- Prerequisites validation

**Usage:**
```bash
./scripts/run-kafka-compatibility-tests.sh [OPTIONS]
```

**Options:**
- `-n, --namespace` - Kubernetes namespace (default: redpanda)
- `-r, --release` - Helm release name (default: redpanda)
- `--parallel` - Run tests in parallel (faster)
- `--sequential` - Run tests sequentially (default)
- `--producer-only` - Run only producer tests
- `--consumer-only` - Run only consumer tests
- `--transactions-only` - Run only transaction tests
- `--compatibility-only` - Run only comprehensive compatibility tests
- `--skip-producer` - Skip producer tests
- `--skip-consumer` - Skip consumer tests
- `--skip-transactions` - Skip transaction tests
- `--skip-compatibility` - Skip comprehensive compatibility tests

### 7. `kafka-compatibility-tests.sh` - Comprehensive Compatibility Tests
Complete Kafka 4.x API compatibility validation suite.

**Features:**
- Basic and batch producer testing
- Consumer and consumer group testing
- Idempotent producer validation
- Transaction support testing
- API version compatibility checks
- Client library compatibility validation
- Comprehensive reporting

**Usage:**
```bash
./scripts/kafka-compatibility-tests.sh [OPTIONS]
```

### 8. `test-producer.sh` - Producer Validation Tests
Focused producer functionality testing.

**Features:**
- Single message production
- Batch message production
- High-throughput testing
- Partition-specific production
- Keyed message testing
- Error handling validation

**Usage:**
```bash
./scripts/test-producer.sh [OPTIONS]
```

**Options:**
- `--topic TOPIC` - Test topic name (default: auto-generated)
- `--message-count COUNT` - Number of messages for throughput test (default: 100)
- `--batch-size SIZE` - Batch size for batch test (default: 10)

### 9. `test-consumer.sh` - Consumer Validation Tests
Focused consumer functionality testing.

**Features:**
- Consumer from beginning/latest/offset
- Consumer group functionality
- Offset management testing
- Message filtering validation
- Error handling validation

**Usage:**
```bash
./scripts/test-consumer.sh [OPTIONS]
```

**Options:**
- `--topic TOPIC` - Test topic name (default: auto-generated)
- `--message-count COUNT` - Number of test messages (default: 50)
- `--consumer-group GROUP` - Consumer group name (default: auto-generated)

### 10. `test-transactions.sh` - Transaction and Idempotent Producer Tests
Kafka 4.x transaction and idempotent producer feature validation.

**Features:**
- Basic idempotent producer testing
- Sequence number handling
- Transaction support validation
- Isolation level testing
- Retry behavior validation
- Exactly-once semantics simulation

**Usage:**
```bash
./scripts/test-transactions.sh [OPTIONS]
```

**Options:**
- `--topic-prefix PREFIX` - Test topic prefix (default: tx-test)
- `--transaction-timeout TIMEOUT` - Transaction timeout in ms (default: 30000)

## Kafka Compatibility Testing Workflow

### Quick Start
```bash
# Run all compatibility tests
./scripts/run-kafka-compatibility-tests.sh

# Run tests in parallel for faster execution
./scripts/run-kafka-compatibility-tests.sh --parallel

# Run specific test suite
./scripts/run-kafka-compatibility-tests.sh --producer-only
```

### Comprehensive Testing
```bash
# 1. Run full compatibility test suite
./scripts/run-kafka-compatibility-tests.sh --parallel

# 2. Run individual test suites for detailed analysis
./scripts/test-producer.sh --message-count 1000
./scripts/test-consumer.sh --message-count 500
./scripts/test-transactions.sh

# 3. Run comprehensive compatibility tests
./scripts/kafka-compatibility-tests.sh
```

### Test Reports

All test scripts generate detailed reports in `/tmp/`:
- `kafka-compatibility-report-*.txt` - Comprehensive compatibility results
- `transaction-test-report-*.txt` - Transaction and idempotent producer results
- `kafka-compatibility-overall-report-*.txt` - Master test runner summary

## High Availability and Failover Testing

### 11. `ha-failover-tests.sh` - Master HA Testing Script
Orchestrates all high availability and failover tests for comprehensive validation.

**Features:**
- Coordinates chaos engineering, failover validation, partition rebalancing, and rolling update tests
- Provides comprehensive and quick test modes
- Cluster health monitoring between test suites
- Consolidated reporting across all test types

**Usage:**
```bash
./scripts/ha-failover-tests.sh [OPTIONS] COMMAND
```

**Commands:**
- `chaos-tests` - Run all chaos engineering tests
- `failover-tests` - Run all failover validation tests
- `rebalancing-tests` - Run all partition rebalancing tests
- `rolling-update-tests` - Run all rolling update tests
- `comprehensive-tests` - Run all HA and failover tests
- `quick-tests` - Run a subset of critical tests (faster)

### 12. `chaos-engineering.sh` - Chaos Engineering Tests
Simulates various failure scenarios to test cluster resilience.

**Features:**
- Single and multiple broker failure simulation
- Node failure simulation (drain/uncordon)
- Network partition simulation
- Storage failure simulation
- Rolling chaos scenarios
- Automated recovery validation

**Usage:**
```bash
./scripts/chaos-engineering.sh [OPTIONS] COMMAND
```

**Commands:**
- `single-broker-failure` - Simulate single broker pod failure
- `multiple-broker-failure` - Simulate multiple broker failures
- `node-failure` - Simulate node failure (drain node)
- `network-partition` - Simulate network partition between brokers
- `storage-failure` - Simulate storage failure
- `rolling-chaos` - Run multiple chaos scenarios sequentially
- `all-scenarios` - Run all chaos scenarios with recovery validation

### 13. `failover-validation.sh` - Automated Failover Tests
Validates automatic failover behavior during broker failures.

**Features:**
- Leader broker failover testing
- Follower broker failover testing
- Partition leader failover validation
- Continuous failover scenarios
- Recovery validation after multiple failures
- Producer/consumer continuity verification

**Usage:**
```bash
./scripts/failover-validation.sh [OPTIONS] COMMAND
```

**Commands:**
- `leader-failover` - Test leader broker failover
- `follower-failover` - Test follower broker failover
- `partition-failover` - Test partition leader failover
- `continuous-failover` - Test continuous failover scenarios
- `recovery-validation` - Test recovery after multiple failures
- `all-tests` - Run all failover validation tests

### 14. `partition-rebalancing.sh` - Partition Rebalancing Tests
Validates automatic partition rebalancing when cluster topology changes.

**Features:**
- Broker addition/removal rebalancing tests
- Node failure rebalancing validation
- Manual rebalancing testing
- Continuous partition distribution monitoring
- Balance score calculation and tracking
- Rebalancing timeout and completion detection

**Usage:**
```bash
./scripts/partition-rebalancing.sh [OPTIONS] COMMAND
```

**Commands:**
- `broker-addition` - Test rebalancing when adding brokers
- `broker-removal` - Test rebalancing when removing brokers
- `node-failure-rebalance` - Test rebalancing after node failure
- `manual-rebalance` - Test manual partition rebalancing
- `continuous-monitoring` - Monitor partition distribution continuously
- `all-tests` - Run all rebalancing tests

### 15. `rolling-update-tests.sh` - Rolling Update Testing
Validates rolling updates without service interruption.

**Features:**
- Configuration update testing
- Resource limit update testing
- Image update simulation
- Annotation update testing
- Continuous traffic during updates
- Service availability monitoring
- Update progress tracking

**Usage:**
```bash
./scripts/rolling-update-tests.sh [OPTIONS] COMMAND
```

**Commands:**
- `config-update` - Test rolling update with configuration changes
- `resource-update` - Test rolling update with resource changes
- `image-update` - Test rolling update with image changes
- `annotation-update` - Test rolling update with annotation changes
- `continuous-traffic` - Test rolling update with continuous traffic
- `all-tests` - Run all rolling update tests

## High Availability Testing Workflows

### Comprehensive HA Testing
```bash
# Run all HA and failover tests
./scripts/ha-failover-tests.sh comprehensive-tests

# Run quick critical tests (faster)
./scripts/ha-failover-tests.sh quick-tests
```

### Individual Test Suites
```bash
# Test chaos engineering scenarios
./scripts/ha-failover-tests.sh chaos-tests

# Test failover behavior
./scripts/ha-failover-tests.sh failover-tests

# Test partition rebalancing
./scripts/ha-failover-tests.sh rebalancing-tests

# Test rolling updates
./scripts/ha-failover-tests.sh rolling-update-tests
```

### Specific Scenario Testing
```bash
# Test single broker failure
./scripts/chaos-engineering.sh single-broker-failure

# Test leader failover
./scripts/failover-validation.sh leader-failover

# Test broker addition rebalancing
./scripts/partition-rebalancing.sh broker-addition

# Test configuration rolling update
./scripts/rolling-update-tests.sh config-update
```

### Continuous Monitoring
```bash
# Monitor partition distribution continuously
./scripts/partition-rebalancing.sh continuous-monitoring

# Monitor with custom interval
./scripts/partition-rebalancing.sh --interval 5 continuous-monitoring
```

## HA Testing Reports

All HA testing scripts generate detailed reports in `/tmp/`:
- `ha-failover-master-report-*.txt` - Master test runner summary
- `chaos-engineering-report-*.txt` - Chaos engineering test results
- `failover-validation-report-*.txt` - Failover validation results
- `partition-rebalancing-report-*.txt` - Partition rebalancing results
- `rolling-update-test-report-*.txt` - Rolling update test results

## Support and Troubleshooting

If you encounter issues:

1. Check prerequisites are installed
2. Verify cluster connectivity: `kubectl cluster-info`
3. Check namespace exists: `kubectl get namespace`
4. Review script logs for specific error messages
5. Use dry-run mode to test configurations
6. Check generated health reports in `/tmp/`
7. For compatibility issues, check generated test reports in `/tmp/`
8. For HA testing issues, check generated HA test reports in `/tmp/`

For additional help, run any script with `--help` or `-h` flag.

## Operational Maintenance Scripts

### 16. `backup-restore.sh` - Backup and Restore Automation
Comprehensive backup and restore functionality for Redpanda clusters.

**Features:**
- Automated backup of Helm configuration, Kubernetes resources, and topic configurations
- Optional data volume backup with compression
- Backup validation and integrity checking
- Automated restore with safety checks
- Scheduled backup automation with CronJob
- Backup retention and cleanup policies
- Archive management with compression support

**Usage:**
```bash
./scripts/backup-restore.sh [OPTIONS] COMMAND
```

**Commands:**
- `backup` - Create a backup of Redpanda data and configuration
- `restore` - Restore Redpanda from a backup
- `list-backups` - List available backups
- `cleanup-backups` - Clean up old backups based on retention policy
- `schedule-backup` - Set up automated backup scheduling
- `validate-backup` - Validate a backup's integrity
- `export-topics` - Export topic configurations
- `import-topics` - Import topic configurations

**Examples:**
```bash
# Create a configuration backup
./scripts/backup-restore.sh backup

# Create a full backup including data
./scripts/backup-restore.sh --include-data backup

# Restore from a specific backup
./scripts/backup-restore.sh --backup-name backup-20240815-120000 restore

# Set up automated daily backups
./scripts/backup-restore.sh schedule-backup
```

### 17. `cluster-scaling.sh` - Cluster Scaling Procedures
Automated scaling procedures for adding/removing Redpanda brokers.

**Features:**
- Safe scale-up and scale-down operations with validation
- Automatic partition rebalancing during scaling
- Resource validation before scaling operations
- Emergency scale-down with minimal safety checks
- Scaling progress monitoring and timeout handling
- Rollback capabilities for failed scaling operations

**Usage:**
```bash
./scripts/cluster-scaling.sh [OPTIONS] COMMAND
```

**Commands:**
- `scale-up TARGET_REPLICAS` - Scale up cluster to target number of replicas
- `scale-down TARGET_REPLICAS` - Scale down cluster to target number of replicas
- `add-brokers COUNT` - Add specified number of brokers to cluster
- `remove-brokers COUNT` - Remove specified number of brokers from cluster
- `status` - Show current cluster scaling status
- `validate-scaling` - Validate cluster can be scaled safely
- `rebalance-partitions` - Manually trigger partition rebalancing
- `monitor-rebalancing` - Monitor partition rebalancing progress
- `emergency-scale-down` - Emergency scale down with minimal safety checks

**Examples:**
```bash
# Scale up to 5 brokers
./scripts/cluster-scaling.sh scale-up 5

# Add 2 brokers to current cluster
./scripts/cluster-scaling.sh add-brokers 2

# Scale down to 3 brokers with rebalancing
./scripts/cluster-scaling.sh scale-down 3

# Check current scaling status
./scripts/cluster-scaling.sh status
```

### 18. `log-management.sh` - Log Rotation and Cleanup Automation
Automated log rotation and cleanup functionality for Redpanda clusters.

**Features:**
- Manual and automated log rotation
- Configurable log retention policies
- Log archiving with compression support
- Emergency cleanup for critical disk space situations
- Log usage analysis and monitoring
- Automated cleanup scheduling with CronJob
- Log export for analysis and troubleshooting

**Usage:**
```bash
./scripts/log-management.sh [OPTIONS] COMMAND
```

**Commands:**
- `rotate-logs` - Rotate Redpanda logs manually
- `cleanup-logs` - Clean up old logs based on retention policy
- `archive-logs` - Archive logs before cleanup
- `setup-logrotate` - Set up automated log rotation
- `setup-cleanup-job` - Set up automated cleanup CronJob
- `show-log-usage` - Show current log disk usage
- `configure-retention` - Configure log retention settings
- `emergency-cleanup` - Emergency cleanup when disk space is critical
- `export-logs` - Export logs for analysis
- `monitor-log-growth` - Monitor log growth patterns

**Examples:**
```bash
# Show current log usage
./scripts/log-management.sh show-log-usage

# Clean up logs older than 7 days
./scripts/log-management.sh cleanup-logs

# Set up automated daily cleanup
./scripts/log-management.sh --schedule daily setup-cleanup-job

# Emergency cleanup when disk is 95% full
./scripts/log-management.sh --emergency-threshold 95 emergency-cleanup
```

### 19. `performance-tuning.sh` - Performance Tuning Configuration Templates
Automated performance tuning and configuration templates for different workloads.

**Features:**
- Workload-specific performance optimization (high-throughput, low-latency, balanced, etc.)
- Hardware-based resource optimization
- Performance analysis and benchmarking
- Configuration templates for different performance profiles
- Automated tuning application with rollback support
- Performance validation and monitoring

**Usage:**
```bash
./scripts/performance-tuning.sh [OPTIONS] COMMAND
```

**Commands:**
- `analyze-performance` - Analyze current cluster performance
- `apply-tuning` - Apply performance tuning configuration
- `create-template` - Create performance tuning template
- `benchmark` - Run performance benchmarks
- `optimize-resources` - Optimize resource allocation
- `tune-for-workload` - Tune configuration for specific workload
- `generate-config` - Generate optimized configuration
- `validate-tuning` - Validate applied tuning settings
- `reset-to-defaults` - Reset to default configuration
- `export-metrics` - Export performance metrics

**Workload Types:**
- `high-throughput` - Optimize for maximum throughput
- `low-latency` - Optimize for minimum latency
- `balanced` - Balance between throughput and latency
- `batch-processing` - Optimize for batch workloads
- `streaming` - Optimize for real-time streaming
- `analytics` - Optimize for analytical workloads

**Examples:**
```bash
# Analyze current performance
./scripts/performance-tuning.sh analyze-performance

# Apply high-throughput tuning
./scripts/performance-tuning.sh --workload-type high-throughput apply-tuning

# Optimize for 8 cores, 16GB RAM, SSD storage
./scripts/performance-tuning.sh --cpu-cores 8 --memory-gb 16 --storage-type ssd optimize-resources

# Run performance benchmarks
./scripts/performance-tuning.sh benchmark
```

## Operational Maintenance Workflows

### Backup and Recovery
```bash
# Set up automated backups
./scripts/backup-restore.sh schedule-backup

# Create manual backup before maintenance
./scripts/backup-restore.sh --include-data --compression backup

# Validate backup integrity
./scripts/backup-restore.sh --backup-name backup-20240815-120000 validate-backup

# Restore from backup if needed
./scripts/backup-restore.sh --backup-name backup-20240815-120000 restore
```

### Cluster Scaling
```bash
# Check current cluster status
./scripts/cluster-scaling.sh status

# Validate scaling capability
./scripts/cluster-scaling.sh validate-scaling

# Scale up cluster safely
./scripts/cluster-scaling.sh --wait-for-ready scale-up 5

# Monitor rebalancing progress
./scripts/cluster-scaling.sh monitor-rebalancing
```

### Log Management
```bash
# Set up automated log management
./scripts/log-management.sh --schedule daily setup-cleanup-job

# Monitor log usage
./scripts/log-management.sh show-log-usage

# Archive logs before cleanup
./scripts/log-management.sh --enable-archive archive-logs

# Emergency cleanup if needed
./scripts/log-management.sh emergency-cleanup
```

### Performance Optimization
```bash
# Analyze current performance
./scripts/performance-tuning.sh analyze-performance

# Apply workload-specific tuning
./scripts/performance-tuning.sh --workload-type streaming --backup-current apply-tuning

# Run benchmarks to validate improvements
./scripts/performance-tuning.sh benchmark

# Validate applied tuning
./scripts/performance-tuning.sh validate-tuning
```

## Maintenance Reports

All operational maintenance scripts generate detailed reports in `/tmp/`:
- `redpanda-performance-analysis-*.txt` - Performance analysis results
- `redpanda-benchmark-*.txt` - Performance benchmark results
- `redpanda-log-growth-*.txt` - Log growth monitoring results
- `redpanda-log-export-*` - Exported logs directory
- `redpanda-tuning-validation-*.txt` - Tuning validation results

For additional help, run any script with `--help` or `-h` flag.