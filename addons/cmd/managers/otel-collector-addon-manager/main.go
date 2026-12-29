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

// The otel-collector-addon-manager command installs OpenTelemetry Collector
// metrics pipelines on the clusters selected by ClusterProfile AddOns.
package main

import (
	"sigs.k8s.io/cluster-inventory-api/addons/cmd/managers/otel-collector-addon-manager/internal/otelcollector"
	"sigs.k8s.io/cluster-inventory-api/addons/internal/managerapp"
	"sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

func main() {
	managerapp.Run("collector.observability.multicluster.x-k8s.io", func() (addonmanager.Driver, error) {
		return &otelcollector.Driver{}, nil
	})
}
