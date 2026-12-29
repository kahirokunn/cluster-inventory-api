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

package addonmanager

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
)

// ClusterGetter returns the engaged connection to a target cluster. The
// multicluster-runtime manager implements it. The Cluster Inventory API
// provider names each cluster after the namespace and name of its
// ClusterProfile.
type ClusterGetter interface {
	GetCluster(ctx context.Context, clusterName multicluster.ClusterName) (cluster.Cluster, error)
}

// ConfigBuilder derives the connection settings that a ClusterProfile
// currently requests. *access.Config implements it.
type ConfigBuilder interface {
	BuildConfigFromCP(profile *inventory.ClusterProfile) (*rest.Config, error)
}

var (
	// errConnecting reports that the provider has not engaged the target yet.
	errConnecting = errors.New("target cluster is not engaged yet")
	// errReconnecting reports that the engaged connection predates the
	// current access settings of the ClusterProfile.
	errReconnecting = errors.New("target connection does not match the ClusterProfile")
)

// connect fills the scope with the connection that the provider engaged for
// the ClusterProfile. The provider reconnects asynchronously, so the engaged
// connection is checked against the settings that the profile requests now.
func connect(ctx context.Context, clusters ClusterGetter, providers ConfigBuilder, scope *Scope) error {
	want, err := providers.BuildConfigFromCP(scope.Profile)
	if err != nil {
		return err
	}
	name := multicluster.ClusterName(client.ObjectKeyFromObject(scope.Profile).String())
	target, err := clusters.GetCluster(ctx, name)
	if errors.Is(err, multicluster.ErrClusterNotFound) {
		// The provider cannot engage settings that yield no transport, such
		// as a malformed CA bundle. Report them instead of waiting for a
		// connection that never comes.
		if _, err := rest.TLSConfigFor(want); err != nil {
			return err
		}
		return errConnecting
	}
	if err != nil {
		return err
	}
	if !sameConnection(target.GetConfig(), want) {
		return errReconnecting
	}
	scope.Target = target.GetClient()
	scope.Config = target.GetConfig()
	scope.HTTPClient = target.GetHTTPClient()
	return nil
}

// sameConnection compares the settings that select and authenticate a cluster.
// Client tuning such as timeouts and rate limits is ignored.
func sameConnection(have, want *rest.Config) bool {
	if have == nil || want == nil {
		return false
	}
	return have.Host == want.Host &&
		have.ServerName == want.ServerName &&
		have.Insecure == want.Insecure &&
		bytes.Equal(have.CAData, want.CAData) &&
		equality.Semantic.DeepEqual(have.ExecProvider, want.ExecProvider) &&
		proxyFor(have) == proxyFor(want)
}

// proxyFor resolves the proxy that a config uses for its own API server.
// Proxy functions cannot be compared directly.
func proxyFor(cfg *rest.Config) string {
	if cfg.Proxy == nil {
		return ""
	}
	server, err := url.Parse(cfg.Host)
	if err != nil {
		return ""
	}
	proxy, err := cfg.Proxy(&http.Request{URL: server})
	if err != nil || proxy == nil {
		return ""
	}
	return proxy.String()
}

// sameTarget reports whether two versions of a ClusterProfile select the same
// cluster through the same access settings. Inventory controllers publish
// heartbeats in the status. Such updates must neither restart reconciliation
// nor prevent cleanup.
func sameTarget(a, b *inventory.ClusterProfile) bool {
	return a.UID == b.UID && a.Generation == b.Generation &&
		a.DeletionTimestamp.IsZero() == b.DeletionTimestamp.IsZero() &&
		equality.Semantic.DeepEqual(a.Status.AccessProviders, b.Status.AccessProviders)
}

// targetChanged passes ClusterProfile updates that change the selected target.
func targetChanged() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldProfile, ok := e.ObjectOld.(*inventory.ClusterProfile)
			if !ok {
				return true
			}
			newProfile, ok := e.ObjectNew.(*inventory.ClusterProfile)
			if !ok {
				return true
			}
			return !sameTarget(oldProfile, newProfile)
		},
	}
}
