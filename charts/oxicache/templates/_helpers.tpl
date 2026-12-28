{{/* A release's name may have dots, a Service's may not. */}}
{{- define "oxicache.fullname" -}}
{{- $release := .Release.Name | replace "." "-" -}}
{{- if contains .Chart.Name $release -}}
{{- $release | trunc 40 | trimAll "-" -}}
{{- else -}}
{{- printf "%s-%s" $release .Chart.Name | trunc 40 | trimAll "-" -}}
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

{{- define "oxicache.logSeedSecret" -}}
{{- .Values.log.seed.existingSecret | default (include "oxicache.fullname" .) -}}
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

{{/* The seed that keys are hashed with. Of a number little would be left. */}}
{{- define "oxicache.logSeed" -}}
{{- $seed := required "set log.seed.value, or log.seed.existingSecret" .Values.log.seed.value -}}
{{- if not (and (kindIs "string" $seed) (regexMatch "^[0-9a-fA-F]{16}$" $seed)) -}}
{{- fail "log.seed.value: 16 hexadecimal digits in quotes, as `openssl rand -hex 8` gives" -}}
{{- end -}}
{{- $seed -}}
{{- end -}}

{{/* The image. A tag of 1.10 from a values file is the number 1.1 by now, and one
     of 20240101 is 2.0240101e+07. */}}
{{- define "oxicache.image" -}}
{{- if kindIs "float64" .Values.image.tag -}}
{{- fail "image.tag is a number: put it in quotes" -}}
{{- end -}}
{{- .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion -}}
{{- end -}}

{{/* extraEnv, without what the chart sets too: of two variables with one name, an
     upgrade that changes either keeps the wrong one, or none. */}}
{{- define "oxicache.extraEnv" -}}
{{- $own := list "OXICACHE_NAME" "OXICACHE_ZONE" "OXICACHE_TOKEN" "OXICACHE_CAPACITY" "OXICACHE_TCP_ADDR" "OXICACHE_MAX_CONNS" "OXICACHE_IDLE_TIMEOUT" "RUST_LOG" -}}
{{- if .Values.http.enabled }}{{ $own = append $own "OXICACHE_HTTP_ADDR" }}{{ end -}}
{{- if .Values.tls.existingSecret }}{{ $own = append $own "OXICACHE_TLS_CERT" }}{{ end -}}
{{- if .Values.snapshot.enabled }}{{ $own = append $own "OXICACHE_SNAPSHOT" }}{{ end -}}
{{- if .Values.log.url }}{{ $own = concat $own (list "OXICACHE_LOG" "OXICACHE_LOG_SEED" "OXICACHE_LOG_PREFIX" "OXICACHE_LOG_REPLICAS" "OXICACHE_LOG_QUEUE" "OXICACHE_LOG_USER" "OXICACHE_LOG_PASSWORD" "OXICACHE_LOG_SASL" "OXICACHE_LOG_CREDENTIALS" "OXICACHE_LOG_CA" "OXICACHE_LOG_CERT") }}{{ end -}}
{{- range .Values.extraEnv }}
{{- if has .name $own }}
{{- fail (printf "extraEnv: %s is set by the chart, from another of the values" .name) }}
{{- end }}
{{- end }}
{{- toYaml .Values.extraEnv -}}
{{- end -}}

{{/* A size as the server takes it: a number of bytes without an exponent. */}}
{{- define "oxicache.size" -}}
{{- if kindIs "string" . }}{{ . }}{{ else }}{{ int64 . }}{{ end -}}
{{- end -}}
