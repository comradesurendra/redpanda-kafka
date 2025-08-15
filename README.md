# Redpanda Kubernetes Deployment

A comprehensive Kubernetes deployment solution for Redpanda Community Edition with web UI management console.

## 🚀 Quick Start

### Prerequisites
- Kubernetes cluster (Docker Desktop, minikube, kind, or cloud provider)
- kubectl configured and connected to your cluster
- Helm 3.x installed

### Simple Deployment (Recommended)
```bash
# Clone or navigate to the project directory
cd redpanda-k8s

# Deploy Redpanda with simple configuration (no monitoring tools)
helm install my-redpanda . -f values-simple.yaml

# Access the web UI
kubectl port-forward -n default svc/my-redpanda-redpanda-k8s-dashboard 8080:8080
# Open: http://localhost:8080
```

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Prerequisites](#prerequisites)
- [Installation Methods](#installation-methods)
- [Configuration Options](#configuration-options)
- [Accessing the UI](#accessing-the-ui)
- [Testing Your Deployment](#testing-your-deployment)
- [Monitoring Setup](#monitoring-setup)
- [Troubleshooting](#troubleshooting)
- [Advanced Usage](#advanced-usage)
- [Contributing](#contributing)

## 🎯 Overview

This project provides a production-ready Helm chart for deploying Redpanda Community Edition on Kubernetes with:

- **Redpanda Cluster**: 3-broker cluster with Kafka 4.x API compatibility
- **Web Console**: Redpanda Console for topic management and monitoring
- **High Availability**: Pod anti-affinity and persistent storage
- **Flexible Configuration**: Multiple deployment options and configurations
- **Automated Scripts**: Deployment automation with validation and rollback
- **No Vendor Lock-in**: Uses community edition with no licensing requirements

### What You Get
✅ **Kafka-compatible streaming platform**  
✅ **Web-based management interface**  
✅ **Persistent data storage**  
✅ **High availability setup**  
✅ **Production-ready configuration**  
✅ **Automated deployment scripts**  

## 🏗️ Architecture

```
┌────────────────────────────────────────────────────────────────┐
│                    Kubernetes Cluster                          │
├────────────────────────────────────────────────────────────────┤
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐ │
│  │   Redpanda-0    │  │   Redpanda-1    │  │   Redpanda-2    │ │
│  │   (Broker)      │  │   (Broker)      │  │   (Broker)      │ │
│  │  Port: 9092     │  │  Port: 9092     │  │  Port: 9092     │ │
│  │  Admin: 9644    │  │  Admin: 9644    │  │  Admin: 9644    │ │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘ │
│           │                     │                     │        │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              Headless Service                           │   │
│  │         (Internal Communication)                        │   │
│  └─────────────────────────────────────────────────────────┘   │
│           │                                                    │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │                ClusterIP Service                        │   │
│  │            (External Access: 9092)                      │   │
│  └─────────────────────────────────────────────────────────┘   │
│                                                                │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │              Redpanda Console                           │   │
│  │               (Web Dashboard)                           │   │
│  │              LoadBalancer: 8080                         │   │
│  └─────────────────────────────────────────────────────────┘   │
└────────────────────────────────────────────────────────────────┘
```

## 📦 Prerequisites

### Required Tools
- **kubectl**: Kubernetes command-line tool
- **helm**: Helm package manager (v3.x)
- **jq**: JSON processor (for scripts)

### Installation Commands

**macOS (using Homebrew):**
```bash
brew install kubectl helm jq
```

**Ubuntu/Debian:**
```bash
sudo apt-get update
sudo apt-get install kubectl helm jq
```

**Windows (using Chocolatey):**
```bash
choco install kubernetes-cli kubernetes-helm jq
```

### Kubernetes Cluster
- **Minimum Resources**: 3 CPU cores, 6GB RAM, 300GB storage
- **Supported Platforms**: 
  - Docker Desktop
  - minikube
  - kind
  - EKS, GKE, AKS
  - On-premises clusters

## 🚀 Installation Methods

### Method 1: Simple Deployment (Recommended)

Perfect for development and testing environments.

```bash
# Deploy with simple configuration
helm install my-redpanda ./redpanda-k8s -f ./redpanda-k8s/values-simple.yaml

# Check deployment status
kubectl get pods -l "app.kubernetes.io/name=redpanda-k8s"

# Access the web UI
kubectl port-forward -n default svc/my-redpanda-redpanda-k8s-dashboard 8080:8080
```

**Features:**
- ✅ 3-broker Redpanda cluster
- ✅ Web console UI
- ✅ Persistent storage
- ✅ No monitoring tools (clean setup)
- ✅ LoadBalancer service for UI access

### Method 2: Automated Deployment

Uses comprehensive automation scripts with validation and rollback.

```bash
# Run automated deployment with all safety features
./redpanda-k8s/scripts/automated-deployment.sh

# Or with custom configuration
./redpanda-k8s/scripts/automated-deployment.sh -f values-simple.yaml
```

**Features:**
- ✅ Pre-flight resource validation
- ✅ Automated backup creation
- ✅ Real-time deployment monitoring
- ✅ Post-deployment health verification
- ✅ Automatic rollback on failures
- ✅ Comprehensive reporting

### Method 3: Step-by-Step Deployment

For users who want full control over the deployment process.

```bash
# 1. Validate cluster resources
./redpanda-k8s/scripts/validate-resources.sh

# 2. Deploy with enhanced validation
./redpanda-k8s/scripts/deploy-with-validation.sh -f values-simple.yaml

# 3. Run health checks
./redpanda-k8s/scripts/health-check.sh

# 4. Run compatibility tests
./redpanda-k8s/scripts/kafka-compatibility-tests.sh
```

### Method 4: Production Deployment

For production environments with monitoring.

```bash
# 1. Install Prometheus Operator (for monitoring)
./redpanda-k8s/scripts/install-prometheus-operator.sh

# 2. Deploy with production configuration
helm install my-redpanda ./redpanda-k8s -f ./redpanda-k8s/values-production.yaml

# 3. Verify monitoring setup
kubectl get servicemonitor,prometheusrule -A
```

## ⚙️ Configuration Options

### Simple Configuration (`values-simple.yaml`)
```yaml
# Minimal configuration for development/testing
statefulset:
  replicas: 3

resources:
  requests:
    cpu: 1000m
    memory: 2Gi
  limits:
    cpu: 2000m
    memory: 4Gi

storage:
  persistentVolume:
    enabled: true
    size: 100Gi
  validation:
    enabled: false  # Skip validation for faster deployment

monitoring:
  enabled: false    # No monitoring tools

dashboard:
  enabled: true     # Web UI enabled
  service:
    type: LoadBalancer  # External access
```

### Production Configuration (`values-production.yaml`)
```yaml
# Full-featured configuration for production
statefulset:
  replicas: 3

resources:
  requests:
    cpu: 2000m
    memory: 4Gi
  limits:
    cpu: 4000m
    memory: 8Gi

storage:
  persistentVolume:
    enabled: true
    size: 500Gi
    storageClass: "fast-ssd"

monitoring:
  enabled: true
  serviceMonitor:
    enabled: true
  prometheusRule:
    enabled: true

auth:
  enabled: true
  sasl:
    enabled: true

tls:
  enabled: true
```

### Custom Configuration
Create your own values file:

```yaml
# my-custom-values.yaml
statefulset:
  replicas: 5  # Scale to 5 brokers

resources:
  requests:
    cpu: 1500m
    memory: 3Gi

storage:
  persistentVolume:
    size: 200Gi
    storageClass: "my-storage-class"

dashboard:
  service:
    type: NodePort
    nodePort: 30080
```

Deploy with custom configuration:
```bash
helm install my-redpanda ./redpanda-k8s -f my-custom-values.yaml
```

## 🌐 Accessing the UI

### Method 1: Port-Forward (Always Works)
```bash
kubectl port-forward -n default svc/my-redpanda-redpanda-k8s-dashboard 8080:8080
```
Access: **http://localhost:8080**

### Method 2: LoadBalancer (Docker Desktop/Cloud)
```bash
# Get the external IP
kubectl get svc my-redpanda-redpanda-k8s-dashboard

# Access via external IP
# Example: http://172.18.0.8:8080
```

### Method 3: NodePort (On-premises)
```bash
# Get node IP and port
kubectl get nodes -o wide
kubectl get svc my-redpanda-redpanda-k8s-dashboard

# Access via node IP and NodePort
# Example: http://192.168.1.100:30080
```

### Method 4: Ingress (Advanced)
```yaml
# Add to your values file
dashboard:
  ingress:
    enabled: true
    className: "nginx"
    hosts:
      - host: redpanda.local
        paths:
          - path: /
            pathType: Prefix
```

## 🧪 Testing Your Deployment

### Basic Connectivity Test
```bash
# Create a test topic
kubectl run redpanda-test --rm -i --tty --image=redpandadata/redpanda:latest --restart=Never -- \
  rpk topic create test-topic --brokers my-redpanda-redpanda-k8s.default.svc.cluster.local:9092

# Produce a test message
kubectl run redpanda-test --rm -i --tty --image=redpandadata/redpanda:latest --restart=Never -- \
  rpk topic produce test-topic --brokers my-redpanda-redpanda-k8s.default.svc.cluster.local:9092

# Consume messages
kubectl run redpanda-test --rm -i --tty --image=redpandadata/redpanda:latest --restart=Never -- \
  rpk topic consume test-topic --brokers my-redpanda-redpanda-k8s.default.svc.cluster.local:9092
```

### Automated Testing
```bash
# Run comprehensive compatibility tests
./redpanda-k8s/scripts/kafka-compatibility-tests.sh

# Run end-to-end validation
./redpanda-k8s/scripts/e2e-validation.sh

# Run health checks
./redpanda-k8s/scripts/health-check.sh
```

### Performance Testing
```bash
# Run performance benchmarks
./redpanda-k8s/scripts/performance-tuning.sh benchmark

# Test high availability
./redpanda-k8s/scripts/ha-failover-tests.sh quick-tests
```

## 📊 Monitoring Setup

### Option 1: No Monitoring (Simple)
Already configured in `values-simple.yaml` - no additional setup needed.

### Option 2: Full Monitoring Stack
```bash
# Install Prometheus Operator
./redpanda-k8s/scripts/install-prometheus-operator.sh

# Deploy with monitoring enabled
helm upgrade my-redpanda ./redpanda-k8s -f ./redpanda-k8s/values-production.yaml

# Access monitoring UIs
kubectl port-forward -n monitoring svc/prometheus-operator-grafana 3000:80
kubectl port-forward -n monitoring svc/prometheus-operator-kube-prom-prometheus 9090:9090
```

**Monitoring Features:**
- ✅ Prometheus metrics collection
- ✅ Grafana dashboards
- ✅ AlertManager notifications
- ✅ Custom alerting rules
- ✅ Performance monitoring

For detailed monitoring setup, see [MONITORING-SETUP.md](redpanda-k8s/MONITORING-SETUP.md).

## 🔧 Troubleshooting

### Common Issues

#### 1. Pods Not Starting
```bash
# Check pod status
kubectl get pods -l "app.kubernetes.io/name=redpanda-k8s"

# Check pod logs
kubectl logs my-redpanda-redpanda-k8s-0

# Check events
kubectl get events --sort-by='.lastTimestamp'
```

#### 2. Storage Issues
```bash
# Check PVCs
kubectl get pvc

# Check storage classes
kubectl get storageclass

# Run storage validation
./redpanda-k8s/scripts/validate-resources.sh
```

#### 3. Service Access Issues
```bash
# Check services
kubectl get svc

# Test internal connectivity
kubectl run debug --rm -i --tty --image=busybox --restart=Never -- \
  wget -qO- http://my-redpanda-redpanda-k8s.default.svc.cluster.local:9092
```

#### 4. Configuration Issues
```bash
# Validate Helm chart
helm lint ./redpanda-k8s

# Check configuration
kubectl get configmap my-redpanda-redpanda-k8s-config -o yaml
```

### Automated Troubleshooting
```bash
# Run comprehensive health check
./redpanda-k8s/scripts/health-check.sh

# Generate troubleshooting report
./redpanda-k8s/scripts/health-check.sh --generate-report

# Check deployment logs
ls /tmp/redpanda-*-report-*.txt
```

### Getting Help
- Check [TROUBLESHOOTING.md](redpanda-k8s/TROUBLESHOOTING.md) for detailed solutions
- Review generated reports in `/tmp/`
- Check Redpanda documentation: https://docs.redpanda.com/
- Community support: https://github.com/redpanda-data/redpanda/discussions

## 🚀 Advanced Usage

### Scaling Your Cluster
```bash
# Scale up to 5 brokers
kubectl patch statefulset my-redpanda-redpanda-k8s -p '{"spec":{"replicas":5}}'

# Or use the scaling script
./redpanda-k8s/scripts/cluster-scaling.sh scale-up 5
```

### Backup and Restore
```bash
# Create backup
./redpanda-k8s/scripts/backup-restore.sh backup

# Schedule automated backups
./redpanda-k8s/scripts/backup-restore.sh schedule-backup

# Restore from backup
./redpanda-k8s/scripts/backup-restore.sh --backup-name backup-20240815-120000 restore
```

### Performance Tuning
```bash
# Analyze current performance
./redpanda-k8s/scripts/performance-tuning.sh analyze-performance

# Apply high-throughput tuning
./redpanda-k8s/scripts/performance-tuning.sh --workload-type high-throughput apply-tuning

# Run benchmarks
./redpanda-k8s/scripts/performance-tuning.sh benchmark
```

### High Availability Testing
```bash
# Test broker failures
./redpanda-k8s/scripts/chaos-engineering.sh single-broker-failure

# Test rolling updates
./redpanda-k8s/scripts/rolling-update-tests.sh config-update

# Run comprehensive HA tests
./redpanda-k8s/scripts/ha-failover-tests.sh comprehensive-tests
```

## 📁 Project Structure

```
redpanda-k8s/
├── Chart.yaml                 # Helm chart metadata
├── values.yaml               # Default configuration
├── values-simple.yaml        # Simple deployment config
├── values-production.yaml    # Production deployment config
├── templates/                # Kubernetes manifests
│   ├── statefulset.yaml     # Redpanda brokers
│   ├── service.yaml         # Kubernetes services
│   ├── configmap.yaml       # Configuration
│   ├── dashboard-*.yaml     # Web console
│   └── monitoring-*.yaml    # Monitoring resources
├── scripts/                 # Automation scripts
│   ├── automated-deployment.sh      # Full automation
│   ├── deploy-with-validation.sh    # Enhanced deployment
│   ├── deploy.sh                    # Basic deployment
│   ├── health-check.sh              # Health validation
│   ├── validate-resources.sh        # Resource validation
│   ├── rollback.sh                  # Rollback automation
│   ├── kafka-compatibility-tests.sh # Compatibility testing
│   ├── e2e-validation.sh            # End-to-end testing
│   ├── performance-tuning.sh        # Performance optimization
│   ├── backup-restore.sh            # Backup/restore
│   ├── cluster-scaling.sh           # Scaling operations
│   ├── ha-failover-tests.sh         # HA testing
│   └── README.md                    # Scripts documentation
├── DEPLOYMENT.md            # Deployment guide
├── MONITORING-SETUP.md      # Monitoring setup guide
├── TROUBLESHOOTING.md       # Troubleshooting guide
└── README.md               # This file
```

## 🤝 Contributing

We welcome contributions! Please see our contributing guidelines:

1. **Fork the repository**
2. **Create a feature branch**: `git checkout -b feature/amazing-feature`
3. **Make your changes** and test thoroughly
4. **Run the test suite**: `./scripts/run-all-tests.sh`
5. **Commit your changes**: `git commit -m 'Add amazing feature'`
6. **Push to the branch**: `git push origin feature/amazing-feature`
7. **Open a Pull Request**

### Development Setup
```bash
# Clone the repository
git clone <repository-url>
cd redpanda-k8s

# Install development dependencies
./scripts/install-dev-dependencies.sh

# Run tests
./scripts/run-tests.sh

# Lint Helm charts
helm lint .
```

## 📄 License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## 🙏 Acknowledgments

- **Redpanda Team** for the excellent streaming platform
- **Kubernetes Community** for the robust orchestration platform
- **Helm Community** for the package management tools
- **Contributors** who help improve this project

## 📞 Support

- **Documentation**: Check the docs in this repository
- **Issues**: Open an issue on GitHub
- **Discussions**: Join community discussions
- **Commercial Support**: Contact for enterprise support options

---

## 🎯 Quick Reference

### Essential Commands
```bash
# Deploy
helm install my-redpanda ./redpanda-k8s -f values-simple.yaml

# Access UI
kubectl port-forward svc/my-redpanda-redpanda-k8s-dashboard 8080:8080

# Check status
kubectl get pods -l "app.kubernetes.io/name=redpanda-k8s"

# Test connectivity
kubectl run test --rm -i --tty --image=redpandadata/redpanda:latest --restart=Never -- \
  rpk cluster info --brokers my-redpanda-redpanda-k8s.default.svc.cluster.local:9092

# Uninstall
helm uninstall my-redpanda
```

### Service Endpoints
- **Kafka API**: `my-redpanda-redpanda-k8s.default.svc.cluster.local:9092`
- **Admin API**: `my-redpanda-redpanda-k8s.default.svc.cluster.local:9644`
- **Web Console**: `http://localhost:8080` (via port-forward)

### Default Credentials
- **No authentication required** for simple deployment
- **Web Console**: No login required
- **Kafka**: No SASL authentication

---

**Happy Streaming with Redpanda! 🚀**