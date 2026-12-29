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

// Package coredns manages the standard cluster DNS service of a target.
package coredns

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"net"
	"reflect"
	"regexp"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discovery "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

//go:embed dns.yaml
var manifests string

//go:embed Corefile
var defaultCorefile string

const (
	namespace       = "kube-system"
	service         = "kube-dns"
	serviceKind     = "Service"
	deployment      = "coredns"
	adoption        = "multicluster.x-k8s.io/adopt-addon-uid"
	configLabel     = "dns.multicluster.x-k8s.io/config"
	inheritedConfig = "dns.multicluster.x-k8s.io/inherited-corefile"
	serviceAddress  = "dns.multicluster.x-k8s.io/service-ip"
)

// Names of the entries in the embedded Deployment that the driver fills in.
const (
	serverContainer = "coredns"
	probeContainer  = "dns-probe"
	configVolume    = "config-volume"
)

// Driver installs CoreDNS as the cluster DNS of a target.
type Driver struct {
	// ProbeImage is the image that provides the readiness probe sidecar. It
	// is the image of this manager, which the target must be able to pull.
	ProbeImage string
}
type parameters struct {
	ImageRepository, Version, Corefile, ClusterDomain, ServiceIP string
	Replicas                                                     int64
}

// kubeadm names the primary service zone first in its kubernetes stanza.
var serviceZone = regexp.MustCompile(`(?m)^[ \t]*kubernetes[ \t]+([^ \t\r\n{#]+)`)
var repository = regexp.MustCompile("^[a-z0-9][a-z0-9./:_-]+$")
var version = regexp.MustCompile("^v?[0-9]+[.][0-9]+[.][0-9]+$")
var errInvalid = errors.New("invalid CoreDNS parameters")
var errConflict = fmt.Errorf("%w: existing DNS resource requires explicit approval", manager.ErrOwnershipConflict)

// ParametersKind implements addonmanager.Driver.
func (*Driver) ParametersKind() schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: "dns.multicluster.x-k8s.io", Version: "v1alpha1", Kind: "CoreDNSParameters"}
}

// ValidateClass implements addonmanager.Driver. Shared parameters select the
// image, the Corefile, the cluster domain and the Service address.
func (*Driver) ValidateClass(shared *install.Resource) error {
	var params parameters
	if install.Spec(shared, &params) != nil || params.Version != "" && !version.MatchString(params.Version) ||
		params.ImageRepository != "" && !repository.MatchString(params.ImageRepository) ||
		params.ClusterDomain != "" && len(validation.IsDNS1123Subdomain(params.ClusterDomain)) > 0 ||
		params.ServiceIP != "" && net.ParseIP(params.ServiceIP) == nil {
		return errInvalid
	}
	return nil
}

// ValidateAddOn implements addonmanager.Driver. Individual parameters may
// only override the replica count.
func (*Driver) ValidateAddOn(_, individual *install.Resource) error {
	var params parameters
	if install.Spec(individual, &params) != nil || params.Corefile != "" || params.Version != "" ||
		params.ClusterDomain != "" || params.ServiceIP != "" || params.ImageRepository != "" {
		return errInvalid
	}
	return nil
}

func (d *Driver) desired(ctx context.Context, scope manager.Scope) (install.Bundle, error) {
	params := parameters{ImageRepository: "coredns/coredns", Version: "1.15.0", Replicas: 2}
	inherited := false
	// Only a resolved scope carries parameters and reads the target for the
	// values that they leave open.
	if scope.Resolved {
		if install.Spec(scope.Shared, &params) != nil || install.Spec(scope.Individual, &params) != nil {
			return nil, errInvalid
		}
		var err error
		if params.ServiceIP == "" {
			if params.ServiceIP, err = serviceIP(ctx, scope); err != nil {
				return nil, err
			}
		}
		if params.Corefile == "" {
			if params.Corefile, err = inheritedCorefile(ctx, scope); err != nil {
				return nil, err
			}
			inherited = params.Corefile != ""
		}
	}
	if params.ServiceIP != "" {
		params.ServiceIP = net.ParseIP(params.ServiceIP).String()
	}
	if params.ClusterDomain == "" {
		params.ClusterDomain = "cluster.local"
		if match := serviceZone.FindStringSubmatch(params.Corefile); len(match) > 1 {
			zone := strings.TrimSuffix(match[1], ".")
			if len(validation.IsDNS1123Subdomain(zone)) == 0 {
				params.ClusterDomain = zone
			}
		}
	}
	if params.Corefile == "" {
		params.Corefile = strings.ReplaceAll(defaultCorefile, "DOMAIN", params.ClusterDomain)
	}
	name := install.RevisionName(deployment, fmt.Sprintf("%x", sha256.Sum256([]byte(params.Corefile))))
	bundle, err := install.Read(strings.NewReader(manifests))
	if err != nil {
		return nil, err
	}
	if err := d.configure(bundle, params, name, inherited); err != nil {
		return nil, err
	}
	bundle.Mark(scope)
	return bundle, nil
}

// configure applies the parameters to the embedded manifests. Each Corefile
// gets its own ConfigMap, so that old replicas keep theirs during a rollout.
func (d *Driver) configure(bundle install.Bundle, params parameters, configName string, inherited bool) error {
	config, workload, svc := bundle.Find("ConfigMap"), bundle.Find("Deployment"), bundle.Find(serviceKind)
	if config == nil || workload == nil || svc == nil {
		return errors.New("embedded CoreDNS manifests are incomplete")
	}

	config.SetName(configName)
	config.Object["data"] = map[string]any{"Corefile": params.Corefile}

	annotations := map[string]string{}
	if inherited {
		annotations[inheritedConfig] = deployment
	}
	if params.ServiceIP != "" {
		annotations[serviceAddress] = params.ServiceIP
	}
	workload.SetAnnotations(annotations)
	if err := unstructured.SetNestedField(workload.Object, params.Replicas, "spec", "replicas"); err != nil {
		return err
	}
	server, err := install.Container(workload, serverContainer)
	if err != nil {
		return err
	}
	server["image"] = params.ImageRepository + ":" + params.Version
	probe, err := install.Container(workload, probeContainer)
	if err != nil {
		return err
	}
	probe["image"] = d.ProbeImage
	probe["args"] = []any{"--domain=" + params.ClusterDomain}
	volume, err := install.Volume(workload, configVolume)
	if err != nil {
		return err
	}
	if err := unstructured.SetNestedField(volume, configName, "configMap", "name"); err != nil {
		return err
	}

	if params.ServiceIP != "" {
		return unstructured.SetNestedField(svc.Object, params.ServiceIP, "spec", "clusterIP")
	}
	return nil
}

// The nodes keep using the original DNS address even if the Service is
// deleted. Only a Deployment owned by this AddOn can supply a recovery IP.
func serviceIP(ctx context.Context, scope manager.Scope) (string, error) {
	var svc corev1.Service
	err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: service}, &svc)
	if err == nil {
		if net.ParseIP(svc.Spec.ClusterIP) == nil {
			return "", fmt.Errorf("%w: existing kube-dns has no ClusterIP", errConflict)
		}
		return svc.Spec.ClusterIP, nil
	}
	if client.IgnoreNotFound(err) != nil {
		return "", err
	}
	dep, err := ownedDeployment(ctx, scope)
	if err != nil || dep == nil {
		return "", err
	}
	if ip := dep.Annotations[serviceAddress]; net.ParseIP(ip) != nil {
		return ip, nil
	}
	return "", nil
}

// ownedDeployment returns the coredns Deployment when this AddOn owns it. It
// returns nil when the Deployment is absent or belongs to someone else.
func ownedDeployment(ctx context.Context, scope manager.Scope) (*appsv1.Deployment, error) {
	var dep appsv1.Deployment
	if err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: deployment}, &dep); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !install.Owns(scope, &dep) {
		return nil, nil
	}
	return &dep, nil
}

func inheritedCorefile(ctx context.Context, scope manager.Scope) (string, error) {
	original, err := install.Get(ctx, scope, legacyConfig())
	if err != nil {
		return "", err
	}
	if original == nil {
		// Losing the source of an inherited configuration must not switch a
		// running installation to the default domain or upstream resolvers.
		dep, err := ownedDeployment(ctx, scope)
		if err != nil {
			return "", err
		}
		if dep != nil && dep.Annotations[inheritedConfig] != "" {
			return "", fmt.Errorf("%w: missing inherited Corefile", errConflict)
		}
		return "", nil
	}
	if !install.Owns(scope, original) && original.GetAnnotations()[adoption] != string(scope.AddOn.UID) {
		return "", errConflict
	}
	config, _, err := unstructured.NestedString(original.Object, "data", "Corefile")
	if err != nil || config == "" {
		return "", fmt.Errorf("%w: missing existing Corefile", errConflict)
	}
	return config, nil
}

func legacyConfig() *install.Resource {
	return install.Ref("v1", "ConfigMap", namespace, deployment)
}

// Claim only explicitly marked objects, after checking the entire set. A failed
// or interrupted transfer can resume without claiming a replacement object.
func claim(ctx context.Context, scope manager.Scope, bundle install.Bundle) error {
	var transfer install.Bundle
	for _, obj := range append(bundle, legacyConfig()) {
		cur, err := install.Get(ctx, scope, obj)
		if err != nil {
			return err
		}
		if obj.GetKind() == serviceKind {
			if err := checkServiceIP(cur, obj); err != nil {
				return err
			}
		}
		if cur == nil || install.Owns(scope, cur) {
			continue
		}
		if cur.GetAnnotations()[adoption] != string(scope.AddOn.UID) || !install.Unowned(cur) {
			return fmt.Errorf("%s %s: %w", obj.GetKind(), obj.GetName(), errConflict)
		}
		if err := checkAdoption(cur, obj); err != nil {
			return err
		}
		transfer = append(transfer, cur)
	}
	for _, cur := range transfer {
		if err := install.Adopt(ctx, scope, cur, adoption); err != nil {
			return err
		}
	}
	return nil
}

// Check immutable fields and DNS routing before transferring ownership.
// After adoption the manager repairs changes to the Service selector.
func checkAdoption(current, desired *install.Resource) error {
	var path []string
	switch desired.GetKind() {
	case "Deployment", serviceKind:
		path = []string{"spec", "selector"}
	case "ClusterRoleBinding":
		path = []string{"roleRef"}
	default:
		return nil
	}
	have, _, _ := unstructured.NestedFieldNoCopy(current.Object, path...)
	want, _, _ := unstructured.NestedFieldNoCopy(desired.Object, path...)
	if !reflect.DeepEqual(have, want) {
		return fmt.Errorf("%w: incompatible %s %s", errConflict, desired.GetKind(), strings.Join(path, "."))
	}
	return nil
}

func checkServiceIP(cur, desired *install.Resource) error {
	ip, _, _ := unstructured.NestedString(desired.Object, "spec", "clusterIP")
	if cur == nil {
		if ip == "" {
			return fmt.Errorf("%w: new kube-dns Service requires serviceIP", manager.ErrInvalidConfiguration)
		}
		return nil
	}
	current, _, _ := unstructured.NestedString(cur.Object, "spec", "clusterIP")
	if ip != "" && current != ip {
		return fmt.Errorf("%w: cannot change the kube-dns ClusterIP", manager.ErrInvalidConfiguration)
	}
	return nil
}

// oldConfigs returns the Corefile revisions other than the active one.
func (*Driver) oldConfigs(ctx context.Context, scope manager.Scope, active string) (install.Bundle, error) {
	return install.OldConfigRevisions(ctx, scope, client.ObjectKey{Namespace: namespace, Name: deployment},
		client.MatchingLabels{configLabel: deployment}, active)
}

func serving(ctx context.Context, scope manager.Scope) (metav1.ConditionStatus, error) {
	var svc corev1.Service
	if err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: service}, &svc); err != nil {
		if client.IgnoreNotFound(err) != nil {
			return metav1.ConditionUnknown, err
		}
		dep, err := ownedDeployment(ctx, scope)
		if err != nil || dep == nil {
			return metav1.ConditionUnknown, err
		}
		return metav1.ConditionFalse, nil
	}
	if !install.Owns(scope, &svc) {
		return metav1.ConditionUnknown, nil
	}
	var endpoints discovery.EndpointSliceList
	err := scope.Target.List(ctx, &endpoints, client.InNamespace(namespace),
		client.MatchingLabels{discovery.LabelServiceName: service})
	if err != nil {
		return metav1.ConditionUnknown, err
	}
	for _, slice := range endpoints.Items {
		for _, ep := range slice.Endpoints {
			if ep.Conditions.Ready != nil && *ep.Conditions.Ready {
				return metav1.ConditionTrue, nil
			}
		}
	}
	return metav1.ConditionFalse, nil
}

// Observe implements addonmanager.Driver. Availability requires a ready
// endpoint behind the kube-dns Service that this AddOn owns.
func (d *Driver) Observe(ctx context.Context, scope manager.Scope) (manager.Observation, error) {
	available, err := serving(ctx, scope)
	if err != nil || !scope.Resolved {
		return manager.Observation{Available: available}, err
	}
	bundle, err := d.desired(ctx, scope)
	if err != nil {
		return manager.Observation{Available: available}, err
	}
	obs, err := bundle.Check(ctx, scope)
	obs.Available = available
	if err != nil || obs.Applied != metav1.ConditionTrue {
		return obs, err
	}
	var dep appsv1.Deployment
	if err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: deployment}, &dep); err != nil {
		return obs, err
	}
	if !install.Settled(&dep) {
		obs.UpToDate = metav1.ConditionFalse
		return obs, nil
	}
	old, err := d.oldConfigs(ctx, scope, bundle.Find("ConfigMap").GetName())
	if len(old) != 0 {
		obs.UpToDate = metav1.ConditionFalse
		obs.Prune = true
	}
	return obs, err
}

// Apply implements addonmanager.Driver. It claims the objects that the target
// administrator approved, applies the request and retires old Corefiles once
// the rollout has finished.
func (d *Driver) Apply(ctx context.Context, scope manager.Scope) error {
	bundle, err := d.desired(ctx, scope)
	if err != nil {
		return err
	}
	if err := claim(ctx, scope, bundle); err != nil {
		return err
	}
	if err := bundle.Ensure(ctx, scope); err != nil {
		return err
	}
	var dep appsv1.Deployment
	if err := scope.Target.Get(ctx, client.ObjectKey{Namespace: namespace, Name: deployment}, &dep); err != nil {
		return err
	}
	if !install.Settled(&dep) {
		return nil
	}
	old, err := d.oldConfigs(ctx, scope, bundle.Find("ConfigMap").GetName())
	if err != nil {
		return err
	}
	_, err = old.Delete(ctx, scope)
	return err
}

// Delete implements addonmanager.Driver. It removes cluster DNS, including an
// adopted Service.
func (d *Driver) Delete(ctx context.Context, scope manager.Scope) (manager.Cleanup, error) {
	bundle, err := d.desired(ctx, scope)
	if err != nil {
		return manager.CleanupUnknown, err
	}
	configs, err := install.AllConfigRevisions(ctx, scope, client.ObjectKey{Namespace: namespace, Name: deployment})
	if err != nil {
		return manager.CleanupBlocked, err
	}
	// The administrator's original Corefile stays the default throughout the
	// installation. Only Delete includes it in the removal scope.
	legacy, err := install.Get(ctx, scope, legacyConfig())
	if err != nil {
		return manager.CleanupBlocked, err
	}
	if legacy != nil && install.Owns(scope, legacy) {
		configs = append(configs, legacy)
	}
	return append(bundle, configs...).Delete(ctx, scope)
}
