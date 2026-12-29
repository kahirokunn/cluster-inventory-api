# AddOn admission webhook

This chart serves admission checks for the `multicluster.x-k8s.io/v1alpha1`
AddOn and AddOnClass APIs. It includes the two CRDs, a webhook Deployment and
Service, and two validating webhook rules:

| Request | Decision | API access needed |
| --- | --- | --- |
| Change an AddOn’s resolved Class | Require both Classes to exist, the same manager name and a non-terminating destination | Get AddOnClasses in any namespace |
| Delete an AddOnClass | Reject while any resolved `spec.classRef` selects it, including pending and terminating AddOns | List AddOns across namespaces |

The chart also installs a ValidatingAdmissionPolicy and binding for AddOnClass
writes. If present, the `multicluster.x-k8s.io/addon-manager` label must equal
`spec.manager.name`. This requires Kubernetes 1.30 or newer.

Both rules use `failurePolicy: Fail`. AddOn updates and AddOnClass deletions are
rejected while the server cannot answer. AddOn status updates do not invoke the
UPDATE rule. The selected addon manager remains responsible for observing
Classes, reporting status, and cleaning up installations.

## TLS configuration

| `tls.method` | Certificate source | Renewal and CA bundle |
| --- | --- | --- |
| `rotator` (default) | The webhook generates a CA and a Service certificate into its Secret | The webhook renews both before they expire and writes the CA bundle of its ValidatingWebhookConfiguration. It uses [cert-controller](https://github.com/open-policy-agent/cert-controller). |
| `helm` | Helm generates a CA and Service certificate | Existing Secrets are reused on upgrade. `tls.helm.renewOnUpgrade=true` replaces the serving certificate using the same CA. |
| `certmanager` | A cert-manager Certificate uses `tls.certManager.issuerRef` | cert-manager renews the Secret and cainjector supplies the webhook CA bundle. The issuer must populate `ca.crt`. |

With `rotator`, the chart creates an empty Secret and grants the webhook two
additional permissions. It may read and watch the Secrets of the release
namespace and update its own Secret. It may read and watch every
ValidatingWebhookConfiguration and update its own. Install the chart into a
namespace that holds no unrelated Secrets. The webhook becomes ready once the
generated certificate is mounted, which can take about a minute after the first
install. The CA is valid for ten years and the serving certificate for one
year. Both are renewed 90 days before they expire.

`tls.helm.caValidityDays`, `tls.helm.certValidityDays` and
`tls.helm.renewOnUpgrade` only take effect with `tls.method: helm`.

The serving certificate covers the webhook Service name and its namespace and
`.svc` DNS names. The chart uses `image.repository` and defaults to the packaged
app version when `image.tag` is empty.
The local image produced by `make docker-build-addon-webhook` corresponds to
`image.repository: addon-webhook` and `image.tag: dev`. The source chart defaults
to a registry repository. The published image tag for a release build comes
from the version used to package the chart, for example `v0.3.0`.
