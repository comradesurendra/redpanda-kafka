{{/*
Storage validation helpers
*/}}

{{/*
Validate storage configuration
*/}}
{{- define "redpanda-k8s.validateStorage" -}}
{{- $storage := .Values.storage -}}

{{/* Validate persistent volume size */}}
{{- if $storage.persistentVolume.enabled -}}
  {{- $size := $storage.persistentVolume.size -}}
  {{- if not $size -}}
    {{- fail "storage.persistentVolume.size is required when persistent volume is enabled" -}}
  {{- end -}}
  
  {{/* Parse size and validate minimum requirements */}}
  {{- $sizeValue := regexFind "^[0-9]+" $size -}}
  {{- $sizeUnit := regexFind "[A-Za-z]+$" $size -}}
  {{- $sizeValueInt := int $sizeValue -}}
  
  {{- if eq $sizeUnit "Gi" -}}
    {{- if lt $sizeValueInt 10 -}}
      {{- fail "storage.persistentVolume.size must be at least 10Gi for Redpanda data storage" -}}
    {{- end -}}
  {{- else if eq $sizeUnit "Ti" -}}
    {{/* Ti is always >= 10Gi, so it's valid */}}
  {{- else if eq $sizeUnit "Mi" -}}
    {{- if lt $sizeValueInt 10240 -}}
      {{- fail "storage.persistentVolume.size must be at least 10Gi (10240Mi) for Redpanda data storage" -}}
    {{- end -}}
  {{- else -}}
    {{- fail "storage.persistentVolume.size must use valid units (Mi, Gi, Ti)" -}}
  {{- end -}}
{{- end -}}

{{/* Validate access modes */}}
{{- if $storage.persistentVolume.enabled -}}
  {{- if not $storage.persistentVolume.accessModes -}}
    {{- fail "storage.persistentVolume.accessModes is required when persistent volume is enabled" -}}
  {{- end -}}
  
  {{- $validAccessModes := list "ReadWriteOnce" "ReadOnlyMany" "ReadWriteMany" "ReadWriteOncePod" -}}
  {{- range $storage.persistentVolume.accessModes -}}
    {{- if not (has . $validAccessModes) -}}
      {{- fail (printf "Invalid access mode '%s'. Valid modes are: %s" . (join ", " $validAccessModes)) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}

{{/* Validate additional volume claim templates */}}
{{- range $storage.additionalVolumeClaimTemplates -}}
  {{- if not .name -}}
    {{- fail "additionalVolumeClaimTemplates entries must have a 'name' field" -}}
  {{- end -}}
  {{- if not .size -}}
    {{- fail (printf "additionalVolumeClaimTemplates entry '%s' must have a 'size' field" .name) -}}
  {{- end -}}
  {{- if not .accessModes -}}
    {{- fail (printf "additionalVolumeClaimTemplates entry '%s' must have 'accessModes' field" .name) -}}
  {{- end -}}
{{- end -}}

{{/* Validate additional volume mounts */}}
{{- range $storage.additionalVolumeMounts -}}
  {{- if not .name -}}
    {{- fail "additionalVolumeMounts entries must have a 'name' field" -}}
  {{- end -}}
  {{- if not .mountPath -}}
    {{- fail (printf "additionalVolumeMounts entry '%s' must have a 'mountPath' field" .name) -}}
  {{- end -}}
{{- end -}}

{{/* Validate storage class configuration */}}
{{- if and $storage.persistentVolume.enabled $storage.persistentVolume.storageClass -}}
  {{- if and (ne $storage.persistentVolume.storageClass "") (ne $storage.persistentVolume.storageClass "-") -}}
    {{/* Storage class name validation - must be valid DNS subdomain */}}
    {{- if not (regexMatch "^[a-z0-9]([-a-z0-9]*[a-z0-9])?$" $storage.persistentVolume.storageClass) -}}
      {{- fail (printf "Invalid storage class name '%s'. Must be a valid DNS subdomain" $storage.persistentVolume.storageClass) -}}
    {{- end -}}
  {{- end -}}
{{- end -}}

{{- end -}}

{{/*
Generate storage warnings for operational considerations
*/}}
{{- define "redpanda-k8s.storageWarnings" -}}
{{- $storage := .Values.storage -}}

{{/* Warn about emptyDir usage in production */}}
{{- if not $storage.persistentVolume.enabled -}}
  {{- printf "WARNING: Using emptyDir storage. Data will be lost when pods are deleted or rescheduled. This is not recommended for production use." | print -}}
{{- end -}}

{{/* Warn about small storage sizes */}}
{{- if $storage.persistentVolume.enabled -}}
  {{- $size := $storage.persistentVolume.size -}}
  {{- $sizeValue := regexFind "^[0-9]+" $size -}}
  {{- $sizeUnit := regexFind "[A-Za-z]+$" $size -}}
  {{- $sizeValueInt := int $sizeValue -}}
  
  {{- if and (eq $sizeUnit "Gi") (lt $sizeValueInt 50) -}}
    {{- printf "WARNING: Storage size %s may be insufficient for production workloads. Consider using at least 100Gi per broker." $size | print -}}
  {{- end -}}
{{- end -}}

{{/* Warn about missing storage class in production */}}
{{- if and $storage.persistentVolume.enabled (eq $storage.persistentVolume.storageClass "") -}}
  {{- printf "WARNING: Using default storage class. Consider specifying a storage class optimized for database workloads." | print -}}
{{- end -}}

{{- end -}}