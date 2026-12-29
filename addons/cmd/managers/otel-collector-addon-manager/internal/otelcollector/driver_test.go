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
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	install "sigs.k8s.io/cluster-inventory-api/addons/internal/installation"
	manager "sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

func TestSharedReceiverChangeRebuildsPipelineAndRevokesClusterAccess(t *testing.T) {
	d := &Driver{}
	shared := object{"replicas": int64(1), "image": object{"repository": "otel/opentelemetry-collector-contrib"},
		"prometheusRemoteWrite": object{"endpoint": "https://metrics.example.org/write", "tls": object{"enabled": true}}}
	local := object{"clusterName": "east", "image": object{"tag": "0.128.0"},
		"resourceAttributes": object{"environment": "${env:HOSTNAME}"}}
	scope := manager.Scope{ManagerName: "test.example.io", Resolved: true,
		AddOn:      &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "one"}},
		Shared:     &unstructured.Unstructured{Object: object{"spec": shared}},
		Individual: &unstructured.Unstructured{Object: object{"spec": local}}}
	if d.ValidateClass(scope.Shared) != nil || d.ValidateAddOn(scope.Shared, scope.Individual) != nil {
		t.Fatal("valid request rejected")
	}
	first, err := manifests(scope)
	if err != nil || !first.clusterAccess || len(first.resources()) != 5 {
		t.Fatalf("default cluster receiver: %v", err)
	}
	shared["receivers"] = object{"otlp": object{"protocols": object{"grpc": object{}}}}
	next, err := manifests(scope)
	if err != nil || next.clusterAccess || len(next.resources()) != 3 || next.digest == first.digest {
		t.Fatalf("receiver change did not replace configuration and remove RBAC: %v", err)
	}
	config := next.config.Object["data"].(object)["collector.yaml"].(string)
	var output object
	if err := yaml.Unmarshal([]byte(config), &output); err != nil {
		t.Fatal(err)
	}
	receivers := output["service"].(object)["pipelines"].(object)["metrics"].(object)["receivers"].([]any)
	if len(receivers) != 1 || receivers[0] != "otlp" || !strings.Contains(config, "$$"+"{env:HOSTNAME}") {
		t.Fatalf("unexpected pipeline: %s", config)
	}
	local["receivers"] = shared["receivers"]
	if d.ValidateAddOn(scope.Shared, scope.Individual) == nil {
		t.Fatal("individual parameters replaced shared receivers")
	}
}

func TestKeepPreviousCollectorResourcesUntilHandover(t *testing.T) {
	scope := manager.Scope{ManagerName: "test.example.io", Resolved: true,
		AddOn:  &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "one"}},
		Shared: &unstructured.Unstructured{Object: object{"spec": object{"replicas": int64(1)}}}}
	first, err := manifests(scope)
	if err != nil {
		t.Fatal(err)
	}
	scope.Shared.Object["spec"].(object)["receivers"] = object{"prometheus": object{}}
	next, err := manifests(scope)
	if err != nil {
		t.Fatal(err)
	}
	scope.Target = fake.NewClientBuilder().WithObjects(first.config, next.config, first.rbac[0], first.rbac[1]).Build()
	retired, err := next.retired(t.Context(), scope)
	if err != nil || len(retired) != 3 || retired[0].GetName() != first.config.GetName() {
		t.Fatal("expected only the old ConfigMap and both RBAC resources", retired, err)
	}
	dep := &appsv1.Deployment{}
	dep.Spec.Replicas = ptr.To(int32(1))
	dep.Spec.Template.Annotations = map[string]string{configHash: next.digest}
	dep.Status = appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 1, AvailableReplicas: 1}
	if next.canRetire(dep) {
		t.Fatal("revoked access while an older replica is running")
	}
	dep.Status.Replicas, dep.Status.AvailableReplicas = 1, 0
	if next.canRetire(dep) {
		t.Fatal("removed configuration before the replacement is available")
	}
	dep.Status.AvailableReplicas = 1
	if !next.canRetire(dep) {
		t.Fatal("kept old configuration and permissions after rollout")
	}
	// Deletion can occur with neither the class nor the current parameters.
	scope.Resolved = false
	scope.Shared = nil
	if _, err := (&Driver{}).Delete(t.Context(), scope); err != nil {
		t.Fatal(err)
	}
	if left, err := install.AllConfigRevisions(t.Context(), scope, configKey(scope)); err != nil || len(left) != 0 {
		t.Fatal("left ConfigMaps after delete", left, err)
	}
}

func TestValidatorStartupFailuresWaitForCorrectedImage(t *testing.T) {
	for _, state := range []corev1.ContainerState{
		{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError"}},
		{Terminated: &corev1.ContainerStateTerminated{Reason: "StartError", ExitCode: 128}},
	} {
		ctx := t.Context()
		scope := manager.Scope{ManagerName: "test.example.io", Resolved: true,
			AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "one"}}}
		d, err := manifests(scope)
		if err != nil {
			t.Fatal(err)
		}
		pod := d.validator(scope, validatorKey(scope))
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "validate", State: state}}
		if state.Terminated != nil {
			pod.Status.Phase = corev1.PodFailed
		}
		scope.Target = fake.NewClientBuilder().WithObjects(pod).Build()
		for range 2 {
			if valid, err := d.validate(ctx, scope); valid || err == nil {
				t.Fatal("startup failure was ignored or the validator was recreated")
			}
		}
		d.digest = "corrected"
		if valid, err := d.validate(ctx, scope); valid || err != nil {
			t.Fatal("failed to retire the previous validator", err)
		}
		if err := scope.Target.Get(ctx, validatorKey(scope), pod); err == nil {
			t.Fatal("failed validator blocked the corrected image")
		}
	}
}

func TestInterruptedValidationRetriesWithoutChangingParameters(t *testing.T) {
	ctx := t.Context()
	scope := manager.Scope{ManagerName: "test.example.io", Resolved: true,
		AddOn: &api.AddOn{ObjectMeta: metav1.ObjectMeta{UID: "one"}}}
	d, err := manifests(scope)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		reason  string
		exit    int32
		invalid bool
	}{
		{"Terminated", 143, false},
		{"", 137, false},
		{"Preempted", 1, false},
		{"", 1, true},
	} {
		pod := d.validator(scope, validatorKey(scope))
		pod.Status.Phase = corev1.PodFailed
		pod.Status.Reason = tc.reason
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
			Name: "validate", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
				Reason: "Error", ExitCode: tc.exit,
			}},
		}}
		scope.Target = fake.NewClientBuilder().WithObjects(pod).Build()
		valid, err := d.validate(ctx, scope)
		if valid || errors.Is(err, manager.ErrInvalidConfiguration) != tc.invalid {
			t.Fatalf("validator failure %+v: %v", tc, err)
		}
		if tc.invalid {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if valid, err := d.validate(ctx, scope); valid || err != nil {
			t.Fatal("cannot retry interrupted validation", err)
		}
		var retry corev1.Pod
		if err := scope.Target.Get(ctx, validatorKey(scope), &retry); err != nil || retry.Status.Phase == corev1.PodFailed {
			t.Fatal("interrupted validator was not replaced", err)
		}
	}
}

func TestExportEvidenceExpiresAndCannotCrossTargetsOrCounterResets(t *testing.T) {
	d := &Driver{}
	now := time.Now()
	for _, tc := range []struct {
		key     string
		sec     int
		counter float64
		want    metav1.ConditionStatus
	}{
		{"east", 0, 100, metav1.ConditionUnknown},
		{"east", 10, 101, metav1.ConditionTrue},
		{"west", 11, 102, metav1.ConditionUnknown},
		{"east", 70, 101, metav1.ConditionTrue},
		{"east", 170, 101, metav1.ConditionFalse},
		{"east", 171, 120, metav1.ConditionTrue},
		{"east", 172, 1, metav1.ConditionUnknown},
		{"east", 750, 1, metav1.ConditionFalse},
		{"west", 780, 121, metav1.ConditionUnknown},
		{"east", 781, 1, metav1.ConditionFalse},
	} {
		if got := d.record(tc.key, tc.counter, now.Add(time.Second*time.Duration(tc.sec)), 0); got != tc.want {
			t.Errorf("after %ds on %s got %s, want %s", tc.sec, tc.key, got, tc.want)
		}
	}
}

func TestSlowReceiversRemainAvailableBetweenSuccessfulExports(t *testing.T) {
	for _, receivers := range []map[string]object{
		{"k8s_cluster": {"collection_interval": "5m"}},
		{"prometheus/self": {"config": object{"global": object{"scrape_interval": "5m"}, "scrape_configs": []any{object{}}}}},
		{"prometheus": {"config": object{"scrape_configs": []any{object{"scrape_interval": "5m"}}}}},
	} {
		p := parameters{Receivers: receivers}
		d := &Driver{}
		now := time.Now()
		d.record("pod", 0, now, p.collectionInterval())
		d.record("pod", 1, now.Add(time.Second), p.collectionInterval())
		if d.record("pod", 1, now.Add(5*time.Minute), p.collectionInterval()) != metav1.ConditionTrue {
			t.Fatal("marked a healthy pipeline unavailable between collections", receivers)
		}
		if d.record("pod", 1, now.Add(7*time.Minute), p.collectionInterval()) != metav1.ConditionFalse {
			t.Fatal("did not detect stalled export", receivers)
		}
	}
}
