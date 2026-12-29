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

// Package otelcollector manages OpenTelemetry metrics pipelines on target clusters.
package otelcollector

import (
	"errors"
	"maps"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
)

type object = map[string]any

type parameters struct {
	Image                 struct{ Repository, Tag string }
	Replicas              int64
	Receivers             map[string]object
	PrometheusRemoteWrite struct {
		Endpoint string
		TLS      struct{ Enabled bool }
	}
	ClusterName        string
	ResourceAttributes map[string]string
}

var (
	imageTag   = regexp.MustCompile("^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$")
	repository = regexp.MustCompile("^[a-z0-9][a-z0-9./:_-]+$")
	errParams  = errors.New("invalid OpenTelemetry Collector parameters")
)

// ParametersKind implements addonmanager.Driver.
func (*Driver) ParametersKind() schema.GroupVersionKind {
	return schema.GroupVersionKind{Group: "observability.multicluster.x-k8s.io", Version: "v1alpha1",
		Kind: "OpenTelemetryCollectorParameters"}
}

// ValidateClass implements addonmanager.Driver. Shared parameters select the
// image repository, the replica count, the receivers and the remote write
// endpoint.
func (*Driver) ValidateClass(shared *install.Resource) error {
	var p parameters
	if install.Spec(shared, &p) != nil || !repository.MatchString(p.Image.Repository) || p.Image.Tag != "" ||
		p.ClusterName != "" || len(p.ResourceAttributes) > 0 || p.Replicas < 1 {
		return errParams
	}
	remote := p.PrometheusRemoteWrite
	endpoint, err := url.Parse(remote.Endpoint)
	if err != nil || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" ||
		(endpoint.Scheme != "https" && endpoint.Scheme != "http") || remote.TLS.Enabled != (endpoint.Scheme == "https") {
		return errParams
	}
	if len(p.Receivers) == 0 && p.Receivers != nil {
		return errParams
	}
	if p.needsClusterAccess() && p.Replicas != 1 {
		return errParams
	}
	return nil
}

// ValidateAddOn implements addonmanager.Driver. Individual parameters select
// the image tag, the cluster name and additional resource attributes.
func (*Driver) ValidateAddOn(_, individual *install.Resource) error {
	var p parameters
	if install.Spec(individual, &p) != nil || !imageTag.MatchString(p.Image.Tag) || p.ClusterName == "" ||
		p.Image.Repository != "" || p.Receivers != nil || p.Replicas != 0 || p.PrometheusRemoteWrite.Endpoint != "" {
		return errParams
	}
	if _, exists := p.ResourceAttributes["k8s.cluster.name"]; exists {
		return errParams
	}
	return nil
}

func (p parameters) needsClusterAccess() bool {
	if p.Receivers == nil {
		return true
	}
	for key := range p.Receivers {
		kind, _, _ := strings.Cut(key, "/")
		if kind == "k8s_cluster" {
			return true
		}
	}
	return false
}

func (p parameters) config() ([]byte, error) {
	if p.Receivers == nil {
		p.Receivers = map[string]object{"k8s_cluster": {}}
	}
	keys := slices.Sorted(maps.Keys(p.Receivers))
	// Prevent expansion of Collector environment variables from per-AddOn attributes.
	attr := func(k, v string) object {
		return object{"key": strings.ReplaceAll(k, "$", "$$"), "value": strings.ReplaceAll(v, "$", "$$"), "action": "upsert"}
	}
	attrs := make([]object, 1, len(p.ResourceAttributes)+1)
	attrs[0] = attr("k8s.cluster.name", p.ClusterName)
	for _, key := range slices.Sorted(maps.Keys(p.ResourceAttributes)) {
		attrs = append(attrs, attr(key, p.ResourceAttributes[key]))
	}
	remote := p.PrometheusRemoteWrite
	return yaml.Marshal(object{
		"receivers":  p.Receivers,
		"processors": object{"resource": object{"attributes": attrs}},
		"exporters": object{"prometheusremotewrite": object{
			"endpoint": remote.Endpoint, "tls": object{"insecure": !remote.TLS.Enabled},
			"resource_to_telemetry_conversion": object{"enabled": true},
		}},
		"extensions": object{"health_check": object{"endpoint": "0.0.0.0:13133"}},
		"service": object{
			"extensions": []string{"health_check"},
			"telemetry": object{"metrics": object{"readers": []object{
				{"pull": object{"exporter": object{"prometheus": object{"host": "0.0.0.0", "port": 8888}}}},
			}}},
			"pipelines": object{"metrics": object{"receivers": keys, "processors": []string{"resource"},
				"exporters": []string{"prometheusremotewrite"}}},
		},
	})
}
