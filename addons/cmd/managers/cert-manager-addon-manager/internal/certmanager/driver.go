/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package certmanager manages a single cert-manager installation per target.
package certmanager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

const (
	currentVersion = "v1.22.0"
	namespace      = "cert-manager"
	crdKind        = "CustomResourceDefinition"
	deploymentKind = "Deployment"
)

// Release manifests are shipped as files named after their version, for
// example cert-manager-v1.22.0.yaml.
const (
	manifestPrefix = "cert-manager-"
	manifestSuffix = ".yaml"
)

// Names of the Deployments in a cert-manager release.
const (
	controllerDeployment = "cert-manager"
	webhookDeployment    = "cert-manager-webhook"
	caInjectorDeployment = "cert-manager-cainjector"
)

// upstreamRegistry is the registry prefix of the images in the release manifests.
const upstreamRegistry = "quay.io/jetstack/"

// Driver installs one cert-manager release per target.
type Driver struct {
	// versions holds the verified release manifests by cert-manager version.
	versions map[string]install.Bundle
}

// parameters is the spec of a CertManagerParameters object.
type parameters struct {
	// Version selects one of the shipped releases. Shared parameters only.
	Version string
	// ImageRegistry replaces the upstream registry. Shared parameters only.
	ImageRegistry string
	// Replicas, WebhookReplicas and CAInjectorReplicas override the replica
	// counts of the three Deployments.
	Replicas, WebhookReplicas, CAInjectorReplicas int64
}

// Load reads only the manifests verified when the manager was packaged. Every
// release manifest in the directory becomes a selectable version, and the
// manifest of the default version must be among them.
func Load(dir string) (*Driver, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	driver := &Driver{versions: make(map[string]install.Bundle)}
	for _, entry := range entries {
		version, ok := manifestVersion(entry.Name())
		if !ok || entry.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			return nil, err
		}
		objects, err := install.Read(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", entry.Name(), err)
		}
		// The shared cert-manager Namespace is not part of the installation.
		objects = slices.DeleteFunc(objects, func(obj *install.Resource) bool { return obj.GetKind() == "Namespace" })
		// Reserve the objects written by the controllers before starting them.
		// The controllers populate the key material and renew the two Leases.
		runtimeObjects, err := install.Read(strings.NewReader(`
apiVersion: v1
kind: Secret
metadata:
  name: cert-manager-webhook-ca
  namespace: cert-manager
  annotations: {cert-manager.io/allow-direct-injection: "true"}
---
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: {name: cert-manager-controller, namespace: kube-system}
---
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: {name: cert-manager-cainjector-leader-election, namespace: kube-system}
`))
		if err != nil {
			return nil, err
		}
		driver.versions[version] = append(runtimeObjects, objects...)
	}
	if driver.versions[currentVersion] == nil {
		return nil, fmt.Errorf("read %s: %w",
			filepath.Join(dir, manifestPrefix+currentVersion+manifestSuffix), fs.ErrNotExist)
	}
	return driver, nil
}

// manifestVersion returns the version that a release manifest is named after.
// It reports false for every other file name.
func manifestVersion(fileName string) (string, bool) {
	rest, prefixed := strings.CutPrefix(fileName, manifestPrefix)
	version, suffixed := strings.CutSuffix(rest, manifestSuffix)
	return version, prefixed && suffixed && strings.HasPrefix(version, "v")
}

// ParametersKind implements addonmanager.Driver.
func (*Driver) ParametersKind() schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: "certificates.multicluster.x-k8s.io",
		Version: "v1alpha1", Kind: "CertManagerParameters"}
}

var registry = regexp.MustCompile("^[a-z0-9][a-z0-9./:_-]*[a-z0-9]$")
var errInvalid = errors.New("invalid cert-manager parameters")

// ValidateClass implements addonmanager.Driver. Shared parameters may select
// a shipped version and an image registry.
func (d *Driver) ValidateClass(shared *install.Resource) error {
	var p parameters
	if install.Spec(shared, &p) != nil || p.Version != "" && d.versions[p.Version] == nil ||
		p.ImageRegistry != "" && !registry.MatchString(p.ImageRegistry) {
		return errInvalid
	}
	return nil
}

// ValidateAddOn implements addonmanager.Driver. Individual parameters may
// only override replica counts.
func (*Driver) ValidateAddOn(_, individual *install.Resource) error {
	var p parameters
	if install.Spec(individual, &p) != nil || p.ImageRegistry != "" || p.Version != "" {
		return errInvalid
	}
	return nil
}

// manifests returns the release that the scope requests, marked as owned by
// its AddOn.
func (d *Driver) manifests(scope manager.Scope) (install.Bundle, error) {
	params := parameters{Version: currentVersion}
	if err := install.Spec(scope.Shared, &params); err != nil {
		return nil, errInvalid
	}
	if err := install.Spec(scope.Individual, &params); err != nil {
		return nil, errInvalid
	}
	result := make(install.Bundle, 0, len(d.versions[params.Version]))
	for _, original := range d.versions[params.Version] {
		obj := original.DeepCopy()
		if obj.GetKind() == deploymentKind {
			if err := params.customize(obj); err != nil {
				return nil, err
			}
		}
		result = append(result, obj)
	}
	result.Mark(scope)
	return result, nil
}

// customize applies the replica count and the image registry to one
// Deployment of the release.
func (p parameters) customize(workload *install.Resource) error {
	replicas := map[string]int64{
		controllerDeployment: p.Replicas,
		webhookDeployment:    p.WebhookReplicas,
		caInjectorDeployment: p.CAInjectorReplicas,
	}[workload.GetName()]
	if replicas > 0 {
		if err := unstructured.SetNestedField(workload.Object, replicas, "spec", "replicas"); err != nil {
			return err
		}
	}
	if p.ImageRegistry == "" {
		return nil
	}
	containers, err := install.Containers(workload)
	if err != nil {
		return err
	}
	for _, container := range containers {
		if image, ok := container["image"].(string); ok {
			container["image"] = p.relocate(image)
		}
		// The controller passes the image of its ACME solver as an argument.
		args, _ := container["args"].([]any)
		for i, arg := range args {
			if value, ok := arg.(string); ok {
				args[i] = p.relocate(value)
			}
		}
	}
	return nil
}

// relocate rewrites the upstream registry prefix in an image reference.
func (p parameters) relocate(value string) string {
	return strings.ReplaceAll(value, upstreamRegistry, p.ImageRegistry+"/")
}

// managed returns the objects of the requested release that this AddOn may
// manage, each with the object that the target holds for it. Do not partially
// install over an existing release or claim its CRDs.
func (d *Driver) managed(ctx context.Context, scope manager.Scope) ([]install.Pair, error) {
	all, err := d.manifests(scope)
	if err != nil {
		return nil, err
	}
	out := make([]install.Pair, 0, len(all))
	for _, obj := range all {
		current, err := install.Get(ctx, scope, obj)
		if err != nil {
			return nil, err
		}
		if current != nil && !install.Owns(scope, current) {
			switch obj.GetKind() {
			case "Lease":
				continue
			case "Secret":
				generated, err := webhookGenerated(ctx, scope, current)
				if err != nil {
					return nil, err
				}
				if generated {
					out = append(out, install.Pair{Desired: obj, Current: current})
					continue
				}
			case crdKind:
				if servesV1(current) {
					continue
				}
			}
			return nil, fmt.Errorf("%w: %s %s", manager.ErrOwnershipConflict, obj.GetKind(), obj.GetName())
		}
		out = append(out, install.Pair{Desired: obj, Current: current})
	}
	return out, nil
}

// A running webhook re-creates its CA after a rotation or accidental
// deletion. An unrelated or pre-existing CA must not be taken over.
func webhookGenerated(ctx context.Context, scope manager.Scope, secret *install.Resource) (bool, error) {
	if !install.Unowned(secret) ||
		secret.GetAnnotations()["cert-manager.io/allow-direct-injection"] != "true" ||
		secret.GetLabels()["app.kubernetes.io/managed-by"] != "cert-manager-webhook" {
		return false, nil
	}
	key := client.ObjectKey{Namespace: namespace, Name: "cert-manager-webhook"}
	established := func(obj client.Object) bool {
		return install.Owns(scope, obj) && !secret.GetCreationTimestamp().Time.Before(obj.GetCreationTimestamp().Time)
	}
	var dep appsv1.Deployment
	if err := scope.Target.Get(ctx, key, &dep); err == nil {
		return established(&dep), nil
	} else if !apierrors.IsNotFound(err) {
		return false, err
	}
	// A regenerated CA may outlive the webhook Deployment. Require both
	// the webhook identity and its Service to predate the replacement.
	for _, obj := range []client.Object{&corev1.ServiceAccount{}, &corev1.Service{}} {
		if err := scope.Target.Get(ctx, key, obj); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		if !established(obj) {
			return false, nil
		}
	}
	return true, nil
}

func recoverCA(ctx context.Context, scope manager.Scope) error {
	current, err := install.Get(ctx, scope, install.Ref("v1", "Secret", namespace, "cert-manager-webhook-ca"))
	if err != nil || current == nil || install.Owns(scope, current) {
		return err
	}
	generated, err := webhookGenerated(ctx, scope, current)
	if err != nil || !generated {
		return err
	}
	return install.Adopt(ctx, scope, current)
}

func servesV1(crd *install.Resource) bool {
	versions, _, _ := unstructured.NestedSlice(crd.Object, "spec", "versions")
	for _, entry := range versions {
		version, ok := entry.(map[string]any)
		if ok && version["name"] == "v1" && version["served"] == true && crd.GetDeletionTimestamp().IsZero() {
			return true
		}
	}
	return false
}

// Apply implements addonmanager.Driver.
func (d *Driver) Apply(ctx context.Context, scope manager.Scope) error {
	pairs, err := d.managed(ctx, scope)
	if err != nil {
		return err
	}
	objects := make(install.Bundle, 0, len(pairs))
	for _, pair := range pairs {
		objects = append(objects, pair.Desired)
	}
	// The namespace can also contain unrelated credentials and workloads.
	// Provision it as a shared prerequisite, outside the installation inventory.
	var ns corev1.Namespace
	err = scope.Target.Get(ctx, client.ObjectKey{Name: namespace}, &ns)
	if apierrors.IsNotFound(err) {
		ns.Name = namespace
		err = scope.Target.Create(ctx, &ns)
	}
	if err != nil {
		return err
	}
	if err := recoverCA(ctx, scope); err != nil {
		return err
	}
	return objects.Ensure(ctx, scope)
}

// Observe implements addonmanager.Driver. Availability requires the three
// Deployments and a webhook that answers a dry-run Issuer request.
func (d *Driver) Observe(ctx context.Context, scope manager.Scope) (manager.Observation, error) {
	var obs manager.Observation
	var conflict error
	if scope.Resolved {
		pairs, err := d.managed(ctx, scope)
		if err == nil {
			obs, err = install.Compare(ctx, scope, pairs)
		}
		if err != nil && !errors.Is(err, manager.ErrOwnershipConflict) {
			return obs, err
		}
		conflict = err
	}
	available, installed := true, false
	for _, name := range []string{controllerDeployment, webhookDeployment, caInjectorDeployment} {
		var dep appsv1.Deployment
		err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &dep)
		if client.IgnoreNotFound(err) != nil {
			return obs, err
		}
		owned := err == nil && install.Owns(scope, &dep)
		if owned {
			installed = true
		}
		if !owned || dep.Status.AvailableReplicas == 0 {
			available = false
		}
		// A Deployment that the target does not have has not rolled out.
		if !install.Rollout(&dep) {
			obs.UpToDate = metav1.ConditionFalse
		}
	}
	if available {
		test := &install.Resource{}
		test.SetAPIVersion("cert-manager.io/v1")
		test.SetKind("Issuer")
		test.SetNamespace(namespace)
		test.SetGenerateName("webhook-check-")
		test.Object["spec"] = map[string]any{"selfSigned": map[string]any{}}
		if err := scope.Target.Create(ctx, test, client.DryRunAll); err != nil {
			// Rejection by the webhook establishes a failed check. Transport
			// or authorization errors do not establish unavailability.
			if !apierrors.IsInvalid(err) && !apierrors.IsInternalError(err) {
				obs.Available = metav1.ConditionUnknown
				return obs, conflict
			}
			available = false
		}
	}
	if installed {
		obs.Available = install.Condition(available)
	}
	return obs, conflict
}
