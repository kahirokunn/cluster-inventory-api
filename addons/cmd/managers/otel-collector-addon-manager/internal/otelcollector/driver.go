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

package otelcollector

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

//go:embed collector.yaml
var collector string

//go:embed rbac.yaml
var permissions string

const (
	namespace  = "kube-system"
	configHash = "multicluster.x-k8s.io/collector-config"
)

// Driver installs an OpenTelemetry Collector metrics pipeline per AddOn.
type Driver struct {
	// mu guards samples.
	mu sync.Mutex
	// samples holds the last exporter counter of each Collector Pod. Export
	// health is judged by the progress of that counter between observations.
	samples map[string]sample
}

// Names of the entries in the embedded Deployment that the driver fills in.
const (
	collectorContainer = "collector"
	configVolume       = "config"
)

// desired is the installation that one AddOn requests.
type desired struct {
	// serviceAccount, config and deployment run the Collector.
	serviceAccount, config, deployment *install.Resource
	// rbac grants the Collector read access to the cluster. It is applied
	// only when a receiver needs it.
	rbac          install.Bundle
	clusterAccess bool
	digest, image string
}

// name returns the name shared by the objects of one AddOn.
func name(scope manager.Scope) string { return "otel-" + string(scope.AddOn.UID) }

// manifests builds the requested installation. For an unresolved scope it
// returns only the object identities, which is what cleanup needs.
func manifests(scope manager.Scope) (desired, error) {
	var d desired
	objects, err := install.Read(strings.NewReader(collector))
	if err != nil {
		return d, err
	}
	d.serviceAccount = objects.Find("ServiceAccount")
	d.config = objects.Find("ConfigMap")
	d.deployment = objects.Find("Deployment")
	if d.rbac, err = install.Read(strings.NewReader(permissions)); err != nil {
		return d, err
	}
	role, binding := d.rbac.Find("ClusterRole"), d.rbac.Find("ClusterRoleBinding")
	if d.serviceAccount == nil || d.config == nil || d.deployment == nil || role == nil || binding == nil {
		return d, errors.New("embedded Collector manifests are incomplete")
	}
	if err := d.rename(name(scope), role, binding); err != nil || !scope.Resolved {
		return d, err
	}

	var shared, individual parameters
	if install.Spec(scope.Shared, &shared) != nil || install.Spec(scope.Individual, &individual) != nil {
		return d, errParams
	}
	shared.ClusterName = individual.ClusterName
	shared.ResourceAttributes = individual.ResourceAttributes
	config, err := shared.config()
	if err != nil {
		return d, err
	}
	d.clusterAccess = shared.needsClusterAccess()
	d.image = shared.Image.Repository + ":" + individual.Image.Tag
	d.digest = fmt.Sprintf("%x", sha256.Sum256(append(config, []byte(d.image)...)))

	// Each configuration gets its own immutable ConfigMap, so that old
	// replicas keep theirs during a rollout.
	d.config.SetName(install.RevisionName(name(scope), d.digest))
	d.config.Object["data"] = object{"collector.yaml": string(config)}
	if err := d.configure(shared); err != nil {
		return d, err
	}
	d.objects().Mark(scope)
	d.rbac.Mark(scope)
	return d, nil
}

// rename gives every object the name of the AddOn and points the references
// between the objects at the new names.
func (d desired) rename(name string, role, binding *install.Resource) error {
	d.serviceAccount.SetName(name)
	d.config.SetName(name)
	d.config.SetLabels(map[string]string{"app.kubernetes.io/instance": name})
	d.deployment.SetName(name)
	role.SetName(name)
	binding.SetName(name)
	binding.Object["subjects"] = []any{object{"kind": "ServiceAccount", "name": name, "namespace": namespace}}
	for _, field := range []struct {
		obj   *install.Resource
		value any
		path  []string
	}{
		{d.deployment, object{"app.kubernetes.io/instance": name}, []string{"spec", "selector", "matchLabels"}},
		{d.deployment, object{"app.kubernetes.io/instance": name}, []string{"spec", "template", "metadata", "labels"}},
		{d.deployment, name, []string{"spec", "template", "spec", "serviceAccountName"}},
		{binding, name, []string{"roleRef", "name"}},
	} {
		if err := unstructured.SetNestedField(field.obj.Object, field.value, field.path...); err != nil {
			return err
		}
	}
	return d.mountConfig(name)
}

// mountConfig points the configuration volume at a ConfigMap.
func (d desired) mountConfig(configMap string) error {
	volume, err := install.Volume(d.deployment, configVolume)
	if err != nil {
		return err
	}
	return unstructured.SetNestedField(volume, configMap, "configMap", "name")
}

// configure applies the resolved parameters to the Deployment.
func (d desired) configure(shared parameters) error {
	for _, field := range []struct {
		value any
		path  []string
	}{
		{shared.Replicas, []string{"spec", "replicas"}},
		{object{configHash: d.digest, intervalAnnotation: shared.collectionInterval().String()},
			[]string{"spec", "template", "metadata", "annotations"}},
		{d.clusterAccess, []string{"spec", "template", "spec", "automountServiceAccountToken"}},
	} {
		if err := unstructured.SetNestedField(d.deployment.Object, field.value, field.path...); err != nil {
			return err
		}
	}
	container, err := install.Container(d.deployment, collectorContainer)
	if err != nil {
		return err
	}
	container["image"] = d.image
	return d.mountConfig(d.config.GetName())
}

// objects returns the objects that run the Collector, in the order in which
// they are applied.
func (d desired) objects() install.Bundle {
	return install.Bundle{d.serviceAccount, d.config, d.deployment}
}

// resources returns everything to apply for the request.
func (d desired) resources() install.Bundle {
	if d.clusterAccess {
		return append(d.rbac, d.objects()...)
	}
	return d.objects()
}

// Observe implements addonmanager.Driver. Availability requires successful
// exports on a running Collector Pod.
func (d *Driver) Observe(ctx context.Context, scope manager.Scope) (manager.Observation, error) {
	var deployment appsv1.Deployment
	err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name(scope)}, &deployment)
	if client.IgnoreNotFound(err) != nil {
		return manager.Observation{}, err
	}
	available := metav1.ConditionUnknown
	if err == nil && install.Owns(scope, &deployment) {
		available = metav1.ConditionFalse
		if deployment.Status.AvailableReplicas > 0 {
			available = d.exporting(ctx, scope)
		}
	}
	if !scope.Resolved {
		return manager.Observation{Available: available}, nil
	}
	desired, err := manifests(scope)
	if err != nil {
		return manager.Observation{}, err
	}
	obs, err := desired.resources().Check(ctx, scope)
	obs.Available = available
	if err != nil || obs.Applied != metav1.ConditionTrue {
		return obs, err
	}
	// A rollback can match the running Deployment exactly while the
	// previous validation Pod is still failing or pulling an image.
	var pod corev1.Pod
	err = scope.Target.Get(ctx, validatorKey(scope), &pod)
	if client.IgnoreNotFound(err) != nil {
		return obs, err
	}
	obs.Prune = err == nil && install.Owns(scope, &pod) && pod.Annotations[configHash] != desired.digest
	if !install.Rollout(&deployment) {
		obs.UpToDate = metav1.ConditionFalse
		return obs, nil
	}
	retired, err := desired.retired(ctx, scope)
	if len(retired) != 0 {
		obs.UpToDate = metav1.ConditionFalse
		obs.Prune = obs.Prune || desired.canRetire(&deployment)
	}
	return obs, err
}

// Old replicas can restart or reconnect while the new image rolls out. Keep
// their immutable configuration and cluster permissions until the handover.
func (d desired) canRetire(dep *appsv1.Deployment) bool {
	return install.Settled(dep) && dep.Spec.Template.Annotations[configHash] == d.digest
}

func (d desired) retired(ctx context.Context, scope manager.Scope) (install.Bundle, error) {
	old, err := install.OldConfigRevisions(ctx, scope, configKey(scope),
		client.MatchingLabels{"app.kubernetes.io/instance": name(scope)}, d.config.GetName())
	if err != nil || d.clusterAccess {
		return old, err
	}
	for _, obj := range d.rbac {
		current, err := install.Get(ctx, scope, obj)
		if err != nil {
			return nil, err
		}
		if current != nil && install.Owns(scope, current) {
			old = append(old, obj)
		}
	}
	return old, nil
}

// configKey names the ConfigMaps that hold the revisions of the Collector
// configuration of one AddOn.
func configKey(scope manager.Scope) client.ObjectKey {
	return client.ObjectKey{Namespace: namespace, Name: name(scope)}
}

// Apply implements addonmanager.Driver. It validates the configuration with
// the selected image before the rollout and retires resources of the previous
// revision after the handover.
func (*Driver) Apply(ctx context.Context, scope manager.Scope) error {
	want, err := manifests(scope)
	if err != nil {
		return err
	}
	if err := install.Ensure(ctx, scope, want.config); err != nil {
		return err
	}
	valid, err := want.validate(ctx, scope)
	if err != nil || !valid {
		return err
	}
	if err := want.resources().Ensure(ctx, scope); err != nil {
		return err
	}
	var dep appsv1.Deployment
	if err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name(scope)}, &dep); err != nil {
		return err
	}
	if !install.Owns(scope, &dep) || !want.canRetire(&dep) {
		return nil
	}
	old, err := want.retired(ctx, scope)
	if err != nil {
		return err
	}
	_, err = old.Delete(ctx, scope)
	return err
}

func validatorKey(scope manager.Scope) client.ObjectKey {
	return client.ObjectKey{Namespace: namespace, Name: name(scope) + "-validate"}
}

// Validate the same immutable file with the selected binary before rollout.
// A completed validator is reusable only for this exact image/config.
func (d desired) validate(ctx context.Context, scope manager.Scope) (bool, error) {
	key := validatorKey(scope)
	var pod corev1.Pod
	err := scope.Target.Get(ctx, key, &pod)
	if apierrors.IsNotFound(err) {
		return false, scope.Target.Create(ctx, d.validator(scope, key))
	}
	if err != nil {
		return false, err
	}
	if !install.Owns(scope, &pod) {
		return false, fmt.Errorf("%w: validation Pod name is occupied", manager.ErrOwnershipConflict)
	}
	if pod.Annotations[configHash] != d.digest || pod.Status.Reason == "Evicted" {
		return false, install.Remove(ctx, scope, &pod)
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != "validate" {
			continue
		}
		if waiting := status.State.Waiting; waiting != nil {
			switch waiting.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName":
				return false, errors.New("cannot pull Collector image for validation")
			case "CreateContainerConfigError", "CreateContainerError", "RunContainerError":
				return false, fmt.Errorf("cannot start Collector validator: %s", waiting.Reason)
			}
		}
		if stopped := status.State.Terminated; stopped != nil {
			switch stopped.Reason {
			case "StartError", "ContainerCannotRun":
				return false, fmt.Errorf("cannot start Collector validator: %s", stopped.Reason)
			case "Error":
				// The validate command exits 1 for invalid configuration.
				// A disrupted Pod can also report Error (e.g. exit 137 or 143).
				if pod.Status.Phase == corev1.PodFailed && pod.Status.Reason == "" &&
					stopped.Signal == 0 && stopped.ExitCode == 1 {
					return false, manager.ErrInvalidConfiguration
				}
			}
		}
	}
	if pod.Status.Phase == corev1.PodFailed {
		// Node failures and resource pressure say nothing about the config.
		return false, install.Remove(ctx, scope, &pod)
	}
	return pod.Status.Phase == corev1.PodSucceeded, nil
}

func (d desired) validator(scope manager.Scope, key client.ObjectKey) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, Annotations: map[string]string{
			install.Owner: string(scope.AddOn.UID), configHash: d.digest}},
		Spec: corev1.PodSpec{
			NodeSelector:                 map[string]string{corev1.LabelOSStable: "linux"},
			AutomountServiceAccountToken: ptr.To(false), RestartPolicy: corev1.RestartPolicyNever,
			SecurityContext: &corev1.PodSecurityContext{RunAsNonRoot: ptr.To(true),
				SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
			Volumes: []corev1.Volume{{Name: "config", VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: d.config.GetName()},
				},
			}}},
			Containers: []corev1.Container{{
				Name: "validate", Image: d.image, Args: []string{"validate", "--config=/conf/collector.yaml"},
				VolumeMounts: []corev1.VolumeMount{{Name: "config", MountPath: "/conf", ReadOnly: true}},
				SecurityContext: &corev1.SecurityContext{ReadOnlyRootFilesystem: ptr.To(true),
					AllowPrivilegeEscalation: ptr.To(false), Capabilities: &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}}},
			}},
		},
	}
}

// Delete implements addonmanager.Driver.
func (*Driver) Delete(ctx context.Context, scope manager.Scope) (manager.Cleanup, error) {
	want, err := manifests(scope)
	if err != nil {
		return manager.CleanupUnknown, err
	}
	configs, err := install.AllConfigRevisions(ctx, scope, configKey(scope))
	if err != nil {
		return manager.CleanupBlocked, err
	}
	check := install.Ref("v1", "Pod", namespace, validatorKey(scope).Name)
	objects := append(want.rbac, configs...)
	return append(objects, want.serviceAccount, want.deployment, check).Delete(ctx, scope)
}
