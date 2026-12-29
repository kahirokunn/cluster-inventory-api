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
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/model"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
)

const intervalAnnotation = "multicluster.x-k8s.io/collector-interval"

// Record the sampling interval on the Pod so a new request cannot change
// how we evaluate a previous revision that is still serving.
func (p parameters) collectionInterval() time.Duration {
	var longest time.Duration
	for key, receiver := range p.Receivers {
		value, _ := receiver["collection_interval"].(string)
		interval, _ := time.ParseDuration(value)
		longest = max(longest, interval)
		if kind, _, _ := strings.Cut(key, "/"); kind != "prometheus" {
			continue
		}
		config, _ := receiver["config"].(object)
		global, _ := config["global"].(object)
		jobs, _ := config["scrape_configs"].([]any)
		for _, entry := range jobs {
			job, _ := entry.(object)
			value, _ := job["scrape_interval"].(string)
			if value == "" {
				value, _ = global["scrape_interval"].(string)
			}
			duration, _ := model.ParseDuration(value)
			longest = max(longest, time.Duration(duration))
		}
	}
	return longest
}

type sample struct {
	confirmed            bool
	value                float64
	lastChange, lastSeen time.Time
}

// This manager configures just one metrics exporter. Check its success counter
// on active Pods, never a historical value from another Pod or target.
var sent = regexp.MustCompile("(?m)^otelcol_exporter_sent_metric_points(?:_total)?(?:[{][^}]*[}])? +([0-9.eE+-]+)")

func (d *Driver) exporting(ctx context.Context, scope manager.Scope) metav1.ConditionStatus {
	core, err := coreclient.NewForConfigAndClient(scope.Config, scope.HTTPClient)
	if err != nil {
		return metav1.ConditionUnknown
	}
	var pods corev1.PodList
	err = scope.Target.List(ctx, &pods, client.InNamespace(namespace),
		client.MatchingLabels{"app.kubernetes.io/instance": name(scope)})
	if err != nil {
		return metav1.ConditionUnknown
	}
	result := metav1.ConditionFalse
	for i := range pods.Items {
		pod := &pods.Items[i]
		if !pod.DeletionTimestamp.IsZero() || pod.Status.Phase != corev1.PodRunning {
			continue
		}
		data, err := core.Pods(namespace).ProxyGet("", pod.Name, "8888", "metrics", nil).DoRaw(ctx)
		if err != nil {
			result = metav1.ConditionUnknown
			continue
		}
		match := sent.FindSubmatch(data)
		var value float64
		if len(match) != 0 {
			value, err = strconv.ParseFloat(string(match[1]), 64)
			if err != nil {
				result = metav1.ConditionUnknown
				continue
			}
		}
		// The exporter creates the counter on first use. Treat absence as
		// zero so a new Pod gets the same startup window as an idle Pod.
		key := fmt.Sprintf("%s/%s/%s", scope.Profile.UID, scope.Config.Host, pod.UID)
		interval, _ := time.ParseDuration(pod.Annotations[intervalAnnotation])
		status := d.record(key, value, time.Now(), interval)
		if status == metav1.ConditionTrue {
			return status
		}
		if status == metav1.ConditionUnknown {
			result = status
		}
	}
	return result
}

func (d *Driver) record(key string, value float64, now time.Time, interval time.Duration) metav1.ConditionStatus {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.samples == nil {
		d.samples = make(map[string]sample)
	}
	for id, seen := range d.samples {
		if id != key && now.Sub(seen.lastSeen) > 10*time.Minute {
			delete(d.samples, id)
		}
	}
	last, ok := d.samples[key]
	if !ok || value < last.value {
		d.samples[key] = sample{value: value, lastChange: now, lastSeen: now}
		return metav1.ConditionUnknown
	}
	if value > last.value {
		d.samples[key] = sample{value: value, lastChange: now, lastSeen: now, confirmed: true}
		return metav1.ConditionTrue
	}
	last.lastSeen = now
	d.samples[key] = last
	// Allow two healthy polling periods for scheduling and export latency.
	if idle := now.Sub(last.lastChange); idle > 150*time.Second && idle-time.Minute > interval {
		return metav1.ConditionFalse
	}
	if last.confirmed {
		return metav1.ConditionTrue
	}
	return metav1.ConditionUnknown
}
