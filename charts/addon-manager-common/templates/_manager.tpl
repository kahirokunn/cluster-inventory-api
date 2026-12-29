{{- /* The image reference of the manager. A chart that passes the image to the manager as an argument uses the same reference. */}}
{{- define "addon-manager.image" -}}
{{ printf "%s:%s" .Values.image.repository (default .Chart.AppVersion .Values.image.tag) }}
{{- end }}

{{- /*
The resources of one manager. A chart whose manager takes arguments of its own
sets the list "managerArgs" on the context before the include.
*/}}
{{- define "addon-manager.resources" }}
{{- $name := printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" }}
{{- $identity := printf "%s-%s" .Release.Namespace $name }}
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ $name }}
  namespace: {{ .Release.Namespace }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: {{ $identity }}
rules:
  {{- /* The rules of the shared controllers come from their kubebuilder markers. */}}
  {{- include "addon-manager.rules" . | trim | nindent 2 }}
  - apiGroups: [{{ .Chart.Annotations.parameterGroup }}]
    resources: [{{ .Chart.Annotations.parameterResource }}]
    verbs: [get, list, watch]
  {{- if .Values.metrics.enabled }}
  {{- /* The metrics endpoint authenticates and authorizes each request. */}}
  - apiGroups: [authentication.k8s.io]
    resources: [tokenreviews]
    verbs: [create]
  - apiGroups: [authorization.k8s.io]
    resources: [subjectaccessreviews]
    verbs: [create]
  {{- end }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: {{ $identity }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: {{ $identity }}
subjects:
  - {kind: ServiceAccount, name: {{ $name }}, namespace: {{ .Release.Namespace }}}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $name }}
  namespace: {{ .Release.Namespace }}
rules:
  - apiGroups: [""]
    resources: [secrets]
    verbs: [get]
  - apiGroups: [coordination.k8s.io]
    resources: [leases]
    verbs: [create, get, update]
  - apiGroups: ["", events.k8s.io]
    resources: [events]
    verbs: [create, patch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $name }}
  namespace: {{ .Release.Namespace }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $name }}
subjects:
  - {kind: ServiceAccount, name: {{ $name }}, namespace: {{ .Release.Namespace }}}
---
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $name }}
  namespace: {{ .Release.Namespace }}
data:
  providers.json: |
    {"providers":[
      {"name":"kubeconfig-secretreader","execConfig":{
        "apiVersion":"client.authentication.k8s.io/v1",
        "command":"/bin/kubeconfig-secretreader-plugin","provideClusterInfo":true
      }},
      {"name":"secretreader","execConfig":{
        "apiVersion":"client.authentication.k8s.io/v1",
        "command":"/bin/secretreader-plugin","provideClusterInfo":true
      }}
    ]}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $name }}
  namespace: {{ .Release.Namespace }}
spec:
  replicas: {{ .Values.replicaCount }}
  strategy:
    rollingUpdate: {maxUnavailable: 0, maxSurge: 1}
  selector:
    matchLabels:
      app.kubernetes.io/name: {{ .Chart.Name }}
      app.kubernetes.io/instance: {{ .Release.Name }}
  template:
    metadata:
      labels:
        app.kubernetes.io/name: {{ .Chart.Name }}
        app.kubernetes.io/instance: {{ .Release.Name }}
    spec:
      nodeSelector: {kubernetes.io/os: linux}
      serviceAccountName: {{ $name }}
      terminationGracePeriodSeconds: 120
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        seccompProfile: {type: RuntimeDefault}
      containers:
        - name: manager
          image: {{ include "addon-manager.image" . | quote }}
          imagePullPolicy: IfNotPresent
          args:
            - --clusterprofile-provider-file=/etc/addon/providers.json
            - --manager-name={{ .Values.managerName }}
            - --leader-elect
            - --leader-election-namespace={{ .Release.Namespace }}
            - --health-probe-bind-address=:8081
            {{- range .managerArgs }}
            - {{ . }}
            {{- end }}
            {{- if .Values.metrics.enabled }}
            - --metrics-bind-address=:{{ .Values.metrics.port }}
            {{- end }}
          ports:
            - {name: probes, containerPort: 8081}
            {{- if .Values.metrics.enabled }}
            - {name: metrics, containerPort: {{ .Values.metrics.port }}}
            {{- end }}
          livenessProbe:
            httpGet: {path: /healthz, port: probes}
          readinessProbe:
            httpGet: {path: /readyz, port: probes}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: [ALL]}
          resources:
            {{- toYaml .Values.resources | nindent 12 }}
          volumeMounts:
            - {name: providers, mountPath: /etc/addon, readOnly: true}
      volumes:
        - name: providers
          configMap:
            name: {{ $name }}
{{- end }}
