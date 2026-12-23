{{- define "oxicache.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "oxicache.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "oxicache.labels" -}}
{{ include "oxicache.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "oxicache.tokenSecret" -}}
{{- .Values.token.existingSecret | default (include "oxicache.fullname" .) -}}
{{- end -}}

{{/* The name of a zone as Kubernetes takes it in an object's name. */}}
{{- define "oxicache.zoneSlug" -}}
{{- . | lower | replace "." "-" | replace "_" "-" | replace ":" "-" | replace "/" "-" | trimAll "-" -}}
{{- end -}}

{{/* The token. A number from a values file is a float by now, and may be another. */}}
{{- define "oxicache.token" -}}
{{- $token := required "set token.value, or token.existingSecret" .Values.token.value -}}
{{- if kindIs "float64" $token -}}
{{- fail "token.value is a number: put it in quotes" -}}
{{- end -}}
{{- toString $token -}}
{{- end -}}

{{/* A size as the server takes it: a number of bytes without an exponent. */}}
{{- define "oxicache.capacity" -}}
{{- $capacity := .Values.capacity -}}
{{- if kindIs "string" $capacity }}{{ $capacity }}{{ else }}{{ int64 $capacity }}{{ end -}}
{{- end -}}
