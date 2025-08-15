# Redpanda Security Configuration

This document describes the security features available in the Redpanda Kubernetes deployment.

## Authentication

### SASL/SCRAM Authentication

To enable SASL/SCRAM authentication, configure the following in your `values.yaml`:

```yaml
auth:
  enabled: true
  sasl:
    enabled: true
    mechanism: SCRAM-SHA-256
    superuser:
      username: admin
      password: "your-secure-password"
    users:
      - username: producer
        password: "producer-password"
        mechanism: SCRAM-SHA-256
      - username: consumer
        password: "consumer-password"
        mechanism: SCRAM-SHA-256
```

### User Management

Users are stored in Kubernetes secrets and can be managed through the Helm values. The superuser has administrative privileges, while regular users can be configured with specific permissions.

## TLS Configuration

### Kafka API TLS

Enable TLS for Kafka API connections:

```yaml
tls:
  enabled: true
  kafka:
    enabled: true
    cert:
      existingSecret: "kafka-tls-secret"  # Optional: use existing secret
      certFile: tls.crt
      keyFile: tls.key
      caFile: ca.crt
    requireClientAuth: false
```

### Admin API TLS

Enable TLS for Admin API connections:

```yaml
tls:
  admin:
    enabled: true
    cert:
      existingSecret: "admin-tls-secret"  # Optional: use existing secret
      certFile: tls.crt
      keyFile: tls.key
      caFile: ca.crt
    requireClientAuth: false
```

### Inter-broker TLS (RPC)

Enable TLS for inter-broker communication:

```yaml
tls:
  rpc:
    enabled: true
    cert:
      existingSecret: "rpc-tls-secret"  # Optional: use existing secret
      certFile: tls.crt
      keyFile: tls.key
      caFile: ca.crt
```

### Certificate Management

You can either:
1. Provide existing secrets with TLS certificates
2. Let the chart create placeholder secrets (replace with actual certificates)
3. Use cert-manager to automatically generate certificates

## Network Security

### Network Policies

Enable network policies to restrict traffic:

```yaml
networkPolicy:
  enabled: true
  ingress:
    # Allow traffic from specific namespaces
    allowedNamespaces:
      - app-namespace
      - monitoring
    # Allow traffic from specific pods
    allowedPods:
      - app: my-producer
      - app: my-consumer
    # Allow traffic from specific IP ranges
    allowedCIDRs:
      - "10.0.0.0/8"
  egress:
    allowDNS: true
    allowedDestinations:
      - namespaceSelector:
          name: external-services
        ports:
          - protocol: TCP
            port: 443
```

### Pod Security

The deployment uses a non-root security context:

```yaml
securityContext:
  runAsUser: 101
  runAsGroup: 101
  fsGroup: 101
```

## Security Best Practices

1. **Enable Authentication**: Always enable SASL authentication in production
2. **Use TLS**: Enable TLS for all communications (Kafka, Admin, RPC)
3. **Network Policies**: Implement network policies to restrict traffic
4. **Strong Passwords**: Use strong, randomly generated passwords
5. **Certificate Rotation**: Regularly rotate TLS certificates
6. **Monitoring**: Monitor authentication failures and security events
7. **Least Privilege**: Grant minimal required permissions to users

## Client Configuration

### Kafka Client with SASL/SCRAM

```properties
bootstrap.servers=redpanda:9092
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="producer" \
  password="producer-password";
ssl.truststore.location=/path/to/truststore.jks
ssl.truststore.password=truststore-password
```

### rpk Configuration

```yaml
rpk:
  kafka_api:
    brokers:
      - redpanda-0.redpanda-headless:9092
    tls:
      ca_file: /etc/tls/kafka/ca.crt
      cert_file: /etc/tls/kafka/tls.crt
      key_file: /etc/tls/kafka/tls.key
    sasl:
      type: scram_sha256
      user: admin
      password: admin-password
```

## Troubleshooting

### Common Issues

1. **Authentication Failures**: Check username/password and mechanism
2. **TLS Handshake Failures**: Verify certificate validity and CA trust
3. **Network Connectivity**: Check network policies and firewall rules
4. **Permission Denied**: Verify user permissions and ACLs

### Debug Commands

```bash
# Test connectivity
kubectl exec -it redpanda-0 -- rpk cluster info

# Check authentication
kubectl exec -it redpanda-0 -- rpk acl list

# Verify TLS configuration
kubectl exec -it redpanda-0 -- openssl s_client -connect localhost:9092 -servername redpanda
```