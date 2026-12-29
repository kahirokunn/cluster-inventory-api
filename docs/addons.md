# ClusterProfile AddOns

Platform administrators define a namespaced `AddOnClass` for each service they offer.
An application team requests the service with an `AddOn` in the same namespace as
its `ClusterProfile`. Both resources use `multicluster.x-k8s.io/v1alpha1`.
A local cluster has a profile just like a spoke. The managers use the current
`v1alpha2` profile's `status.accessProviders` in both cases.

| Chart and image name | Default `spec.manager.name` | Parameters kind |
| --- | --- | --- |
| `otel-collector-addon-manager` | `collector.observability.multicluster.x-k8s.io` | `OpenTelemetryCollectorParameters` |
| `cert-manager-addon-manager` | `cert-manager.certificates.multicluster.x-k8s.io` | `CertManagerParameters` |
| `coredns-addon-manager` | `coredns.dns.multicluster.x-k8s.io` | `CoreDNSParameters` |

Each chart includes its own parameters CRD, ServiceAccount, permissions, access
provider configuration and leader-elected Deployment. Setting `metrics.enabled`
serves Prometheus metrics over HTTPS to clients that are authorized to read them. The [admission chart](../charts/addon-webhook)
contains the shared API CRDs and admission rules. Manager selection uses
`spec.manager.name`. The optional `multicluster.x-k8s.io/addon-manager` label
supports filtering. A change to `classRef` can select a different class served
by the same manager. Omitting a reference namespace means the namespace of the
object containing the reference.

## Permissions and ownership

The bundled `secretreader` and `kubeconfig-secretreader` providers read connection
Secrets using the manager's ServiceAccount. The chart grants Secret reads only
in the release namespace. Separate namespaces isolate the managers' Secret
access. Anyone who can change profile access settings controls where those
credentials are used. Only trusted administrators should write profiles, classes
and shared parameters. Keep credentials out of parameter objects and ConfigMaps.

An AddOn writer can select any class and reference parameters outside their
namespace, even without permission to read those objects. Use admission policy
to restrict who can select privileged classes, especially cluster DNS. Grant
the profile's target identity permissions for the specific manager.

| Manager | Target access |
| --- | --- |
| Collector | Manage ServiceAccounts, ConfigMaps, validation Pods and Deployments in `kube-system`. List Pods and ConfigMaps and get `pods/proxy` for exporter counters. Read the collector's ClusterRole and binding even when the cluster receiver is disabled. Manage these objects when enabling or removing cluster access. |
| cert-manager | Manage the [upstream release resources](https://github.com/cert-manager/cert-manager/releases), including cluster RBAC, CRDs and admission webhooks. Read or create the namespace, manage the webhook CA Secret and leader Leases, list all six custom resource kinds across namespaces and create dry-run Issuers. |
| CoreDNS | Manage the DNS Service, Deployment, ServiceAccount and ConfigMaps in `kube-system`, and the `system:coredns` ClusterRole and binding. List ConfigMaps and EndpointSlices in `kube-system`. |

Managing objects requires get, create, patch and delete. Kubernetes also checks
that the identity can grant the RBAC permissions in the installation.
Managers track resources using the `multicluster.x-k8s.io/addon-uid` annotation.
Each manager applies its resources with its manager name as the server-side
apply field manager.
A target change verifies the installation on the newly selected cluster. Resources
on the previous cluster remain in place. The default deletion policy is `Delete`.
`Orphan` leaves the current installation running and releases the finalizer,
including when deletion is waiting for access or dependents.

Removing an installation needs the ClusterProfile for access to the target.
Delete the AddOns before their ClusterProfile. An AddOn with the `Delete`
policy whose profile is already gone, for example because the whole namespace
was deleted, stays terminating and reports `CleanupBlocked`. It finishes once
the profile exists again or the policy is changed to `Orphan`.

## OpenTelemetry Collector

The shared parameters select the image repository, replica count, receiver
configuration and Prometheus remote write endpoint. The AddOn selects an image
tag, cluster name and additional resource attributes. This example uses the
[KEP-6510](https://github.com/kubernetes/enhancements/pull/6511) parameter layout
with this manager's API group and name.

```yaml
apiVersion: observability.multicluster.x-k8s.io/v1alpha1
kind: OpenTelemetryCollectorParameters
metadata: {namespace: platform-system, name: metrics}
spec:
  image: {repository: otel/opentelemetry-collector-contrib}
  replicas: 1
  prometheusRemoteWrite:
    endpoint: https://prometheus.monitoring.example.com/api/v1/write
    tls: {enabled: true}
---
apiVersion: multicluster.x-k8s.io/v1alpha1
kind: AddOnClass
metadata: {namespace: platform-system, name: metrics}
spec:
  manager: {name: collector.observability.multicluster.x-k8s.io}
  parametersRef:
    group: observability.multicluster.x-k8s.io
    kind: OpenTelemetryCollectorParameters
    name: metrics
---
apiVersion: observability.multicluster.x-k8s.io/v1alpha1
kind: OpenTelemetryCollectorParameters
metadata: {namespace: fleet-prod, name: east}
spec:
  image: {tag: "0.167.0"}
  clusterName: east
  resourceAttributes: {deployment.environment.name: production}
---
apiVersion: multicluster.x-k8s.io/v1alpha1
kind: AddOn
metadata: {namespace: fleet-prod, name: metrics-east}
spec:
  classRef: {namespace: platform-system, name: metrics}
  clusterProfileRef: {name: east}
  parametersRef:
    group: observability.multicluster.x-k8s.io
    kind: OpenTelemetryCollectorParameters
    name: east
```

Omitting `spec.receivers` enables `k8s_cluster`, which requires one replica.
An explicit map replaces the default. For example, the following shared field
collects the Collector's own metrics instead. Only the cluster receiver enables
the bundled read-only cluster RBAC and service account token. Other receivers
must work with the selected image and the available network and permissions.

```yaml
receivers:
  prometheus:
    config:
      scrape_configs:
        - job_name: collector
          scrape_interval: 15s
          static_configs:
            - targets: ["127.0.0.1:8888"]
```

The manager builds the metrics pipeline and validates it with the selected
Collector image. The validator and new Pods mount the same immutable ConfigMap.
Older Pods keep their configuration and cluster access until the new replicas
are available and the rollout is complete. The target must be
able to reach a remote write receiver. TLS requires HTTPS and a trusted server
certificate. Availability requires successful exports on a current Pod. The
first counter sample alone cannot establish success. A stalled counter makes
the pipeline unavailable after 150 seconds or the longest configured
`collection_interval` or Prometheus `scrape_interval` plus one minute,
whichever is longer.

## cert-manager

One installation serves a target cluster. The manager ships checksum-verified
manifests for `v1.21.4` and `v1.22.0` (default). A shared `imageRegistry` can
replace `quay.io/jetstack`. Individual parameters may override only `replicas`,
`webhookReplicas` and `caInjectorReplicas`.

```yaml
apiVersion: certificates.multicluster.x-k8s.io/v1alpha1
kind: CertManagerParameters
metadata: {namespace: platform-system, name: certificates}
spec: {version: v1.22.0, webhookReplicas: 2}
---
apiVersion: multicluster.x-k8s.io/v1alpha1
kind: AddOnClass
metadata: {namespace: platform-system, name: certificates}
spec:
  manager: {name: cert-manager.certificates.multicluster.x-k8s.io}
  parametersRef: {group: certificates.multicluster.x-k8s.io, kind: CertManagerParameters, name: certificates}
---
apiVersion: multicluster.x-k8s.io/v1alpha1
kind: AddOn
metadata: {namespace: fleet-prod, name: certificates-east}
spec:
  classRef: {namespace: platform-system, name: certificates}
  clusterProfileRef: {name: east}
```

Availability requires the controller, webhook and CA injector and a successful
dry-run Issuer request. Existing CRDs serving v1 stay under their original
owner. The manager creates missing CRDs. Any Issuer, ClusterIssuer, Certificate,
CertificateRequest, Order or Challenge, or a failed check for them, blocks
deletion. The manager preserves the shared `cert-manager` namespace and removes
only its own resources, including its CRDs.

## CoreDNS

The manager serves the standard `kube-system/kube-dns` Service. For a new
installation, `serviceIP` must match the DNS address configured on the nodes.
An existing Service keeps its ClusterIP. The manager
records that address on the managed Deployment so it can recreate a deleted
Service at the same address even when `serviceIP` is omitted. The default image is
`coredns/coredns:1.15.0`. Shared `imageRepository` and `version` select the exact
registry path and tag, for example `registry.k8s.io/coredns/coredns` and
`v1.13.1` for a kubeadm installation.
Without a shared `corefile`, the manager
uses the adopted `coredns` ConfigMap's Corefile, or the
[default Corefile](../addons/cmd/managers/coredns-addon-manager/internal/coredns/Corefile) for a fresh installation.
Losing the original ConfigMap blocks reconciliation of an inherited configuration.
A shared `corefile` overrides that choice. It needs health and ready
endpoints on ports 8080 and 8181 and Kubernetes service discovery for the
specified domain. The probe defaults to the first zone in a kubeadm-style
`kubernetes` directive, or `cluster.local` without such a directive. Other
Corefile layouts need an explicit `clusterDomain`. Only `replicas` can be
overridden per AddOn.

```yaml
apiVersion: dns.multicluster.x-k8s.io/v1alpha1
kind: CoreDNSParameters
metadata: {namespace: platform-system, name: dns}
spec: {serviceIP: 10.96.0.10, clusterDomain: cluster.local, version: "1.15.0", replicas: 2}
---
apiVersion: multicluster.x-k8s.io/v1alpha1
kind: AddOnClass
metadata: {namespace: platform-system, name: dns}
spec:
  manager: {name: coredns.dns.multicluster.x-k8s.io}
  parametersRef: {group: dns.multicluster.x-k8s.io, kind: CoreDNSParameters, name: dns}
---
apiVersion: multicluster.x-k8s.io/v1alpha1
kind: AddOn
metadata: {namespace: fleet-prod, name: dns-east}
spec:
  classRef: {namespace: platform-system, name: dns}
  clusterProfileRef: {name: east}
```

Takeover requires the target administrator's
`multicluster.x-k8s.io/adopt-addon-uid` annotation matching the AddOn UID on
each existing object. For kubeadm these are Service `kube-dns`, Deployment,
ServiceAccount and ConfigMap `coredns`, and ClusterRole and ClusterRoleBinding
`system:coredns`. The Service and Deployment selectors must both match only
`k8s-app: kube-dns`. The binding must already reference ClusterRole
`system:coredns`.
The target also pulls the manager image for a readiness probe. Each new Pod
must resolve the Kubernetes Service address locally over UDP and TCP. Old
replicas keep their original configuration during the rolling update.

**Deleting the AddOn with the default policy removes cluster DNS**, including
an adopted Service. `Orphan` preserves it. Neither policy restores a previous
installation. An orphan retains its old ownership annotations. Adoption by a new
AddOn requires the target administrator to remove the former `addon-uid` after
confirming that its owner has stopped, and authorize the new UID on each existing
resource, including the active versioned ConfigMap.

## Packaging and the Go library

`make addon-images` produces local multi-platform OCI archives with provenance
and SBOM attestations. `make addon-charts` packages each standalone chart with
its dependencies. Both take `VERSION` as the image tag. Chart values
`image.repository` and `image.tag` select a particular build. The default
registry path is a naming convention and does not imply that images are published.

The webhook and the managers are a nested Go module in [`addons/`](../addons).
Their dependencies, such as controller-runtime and multicluster-runtime, stay
out of the API module that other projects import.

Programs live under `addons/cmd`, grouped by how they are installed. `core`
holds what every inventory cluster installs once, which is the webhook.
`managers` holds one directory per manager, named after its image and chart.
That directory contains the manager, the code only it uses, any helper program
that ships in its image and an optional `assets.mk` for files it needs beside
its binary. Adding a manager means adding one such directory and one chart.

[SetupWithManager](../addons/pkg/addonmanager/setup.go) registers one driver with a
[multicluster-runtime](https://github.com/kubernetes-sigs/multicluster-runtime)
manager. The controllers run on the inventory cluster. Drivers declare a
parameter kind, validate shared and individual inputs, observe installation
state and implement retryable application and cleanup. The library watches
profiles, classes and both sets of parameters. It manages finalizers and writes
the six standard conditions together. `Applied` tracks the whole requested
installation, `UpToDate` includes rollout progress and drift, and `Available`
tracks actual usability. A spec generation alone cannot establish whether a
referenced object changed.

## Connections to target clusters

The Cluster Inventory API provider of multicluster-runtime keeps one connection
per ClusterProfile and replaces it when `status.accessProviders` changes. A
manager compares the connection with the current profile before it reads or
writes a target. Until both agree it reports `ClusterProfileResolved=Unknown`.
The reason is `Connecting` while the provider has no connection yet, and
`Reconnecting` while the connection still uses access settings that the profile
has since replaced. Access settings that cannot produce a connection, such as a
malformed CA bundle, are reported as `InvalidAccess` instead.

A manager has no connections right after it starts. That says nothing about the
installations, so while the reason is `Connecting` it keeps the last reported
`Applied`, `UpToDate` and `Available` for one minute before it sets them to
Unknown. A restart or a change of leader therefore does not flip healthy
installations to Unknown.

Targets are read without a cache, so the permissions
listed under [Permissions and ownership](#permissions-and-ownership) are
sufficient.

A change on a target raises no event on the inventory cluster. Each manager
therefore polls its installations: every 5 seconds while one is changing,
every 15 seconds while it waits for a change on the target, and every 30
seconds once it is steady. A failed reconcile is retried with a backoff of at
most one minute.

The provider cannot compare the connection settings of a profile that sets
`proxyURL`. It reconnects such a profile on every ClusterProfile update,
including status heartbeats. Reconciliation stays correct, but connections are
re-established more often than necessary.

The module pins multicluster-runtime to a commit of its main branch. The latest
release, v0.25.3, still reads `v1alpha1` ClusterProfiles.
