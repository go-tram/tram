{{/* The name of the chart, or nameOverride. */}}
{{- define "tram.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
The full name of the resources: fullnameOverride, or the release name with the
chart name unless the release name already contains it.
*/}}
{{- define "tram.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/* The labels of every resource. */}}
{{- define "tram.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{ include "tram.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/* The labels that select the dispatcher's pods. */}}
{{- define "tram.selectorLabels" -}}
app.kubernetes.io/name: {{ include "tram.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: dispatcher
{{- end }}

{{/* The dispatcher's service account. */}}
{{- define "tram.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "tram.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/* The dispatcher's image, with the chart's appVersion as default tag. */}}
{{- define "tram.image" -}}
{{- printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{/*
The namespaces of dispatcher.watchNamespaces as a JSON list, without empty
entries: `helm --set 'dispatcher.watchNamespaces={}'` sets [""], which means all
namespaces like the empty list. Use it with `include ... | fromJsonArray`.
*/}}
{{- define "tram.watchNamespaces" -}}
{{- compact (default (list) .Values.dispatcher.watchNamespaces) | toJson -}}
{{- end }}

{{/*
Name of the secret with the UI's OIDC client secret and session key.
*/}}
{{- define "tram.uiSecretName" -}}
{{- default (printf "%s-ui" (include "tram.fullname" .)) .Values.ui.existingSecret }}
{{- end }}

{{/*
The UI's sign-in: proxy or none; oidc is the old name of proxy (ADR 0022).
*/}}
{{- define "tram.uiAuth" -}}
{{- $auth := .Values.ui.auth | default "proxy" -}}
{{- if eq $auth "oidc" }}proxy{{ else if has $auth (list "proxy" "none") }}{{ $auth }}{{ else }}{{ fail (printf "ui.auth must be proxy or none, not %q" $auth) }}{{ end -}}
{{- end }}
