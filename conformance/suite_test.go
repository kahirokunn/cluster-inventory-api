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

package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	discoveryfake "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	coreclient "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	restfake "k8s.io/client-go/rest/fake"
	clienttesting "k8s.io/client-go/testing"
	cp "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	cpclient "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned"
	cpfake "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned/fake"
	inventoryclient "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned/typed/apis/v1alpha2"
)

const (
	testManager     = "manager"
	testInventory   = "inventory"
	testOther       = "other"
	testVersion     = "v1.35.0"
	testVersionPath = "/version"
	testKubeconfig  = "hub.yaml"
)

var testProfileResource = cp.ClusterProfileSchemeGroupVersionResource.Resource

func sampleProfile(name, namespace, id string) *cp.ClusterProfile {
	return &cp.ClusterProfile{
		ObjectMeta: metav1.ObjectMeta{
			Name:            name,
			Namespace:       namespace,
			UID:             types.UID(name + "-uid"),
			ResourceVersion: "1",
			Labels: map[string]string{
				cp.LabelClusterManagerKey:    testManager,
				cp.LabelInventoryMemberIDKey: id,
			},
		},
		Spec: cp.ClusterProfileSpec{ClusterManager: cp.ClusterManager{Name: testManager}},
		Status: cp.ClusterProfileStatus{
			Version: cp.ClusterVersion{Kubernetes: testVersion},
			Conditions: []metav1.Condition{
				{Type: cp.ClusterConditionControlPlaneHealthy, Status: metav1.ConditionTrue},
				{Type: Joined, Status: metav1.ConditionTrue},
			},
		},
	}
}

func sampleOptions(objects ...runtime.Object) (Options, *kubefake.Clientset, *cpfake.Clientset) {
	k := kubefake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testInventory}})
	d := k.Discovery().(*discoveryfake.FakeDiscovery)
	d.Resources = []*metav1.APIResourceList{
		{
			GroupVersion: cp.GroupVersion.String(),
			APIResources: []metav1.APIResource{{Name: testProfileResource, Kind: cp.ClusterProfileKind, Namespaced: true}},
		},
	}
	d.FakedServerVersion = &version.Info{GitVersion: testVersion}
	c := cpfake.NewSimpleClientset(objects...)
	return Options{
		Namespace:         testInventory,
		ClusterManager:    testManager,
		Kubernetes:        k,
		ClusterInventory:  c,
		SupportedFeatures: SupportedFeatureNames(),
		RunMode:           Submission,
		Suite:             Source{Version: "v0.1.0", Revision: strings.Repeat("b", 40)},
		Implementation: Implementation{
			Organization: "example",
			Project:      testManager,
			Source:       Source{Version: "v1.0.0", Revision: strings.Repeat("a", 40)},
			Mode:         "default",
			URL:          "https://example.com/manager",
			Contact:      []string{"@maintainer"},
			Reproduction: "https://example.com/manager/commit/" + strings.Repeat("a", 40),
		},
	}, k, c
}

func findResult(t *testing.T, r ConformanceReport, id string) TestResult {
	t.Helper()
	for _, test := range r.Profiles[0].Tests {
		if test.ID == id {
			return test
		}
	}
	t.Fatalf("missing check %s", id)
	return TestResult{}
}

func assertReadOnly(t *testing.T, k *kubefake.Clientset, c *cpfake.Clientset) {
	t.Helper()
	for _, actions := range [][]clienttesting.Action{k.Actions(), c.Actions()} {
		for _, action := range actions {
			if action.GetVerb() != "get" && action.GetVerb() != "list" {
				t.Fatalf("observer wrote resources: %+v", action)
			}
		}
	}
}

func denyProfileList(c *cpfake.Clientset) {
	c.PrependReactor("list", testProfileResource, func(clienttesting.Action) (bool, runtime.Object, error) {
		resource := cp.ClusterProfileSchemeGroupVersionResource.GroupResource()
		return true, nil, apierrors.NewForbidden(resource, "", errors.New("denied"))
	})
}

func TestUnitRunObservesWithoutWriting(t *testing.T) {
	o, k, c := sampleOptions(sampleProfile("a", testInventory, "id-a"), sampleProfile("b", testInventory, "id-b"))
	o.ExpectedClusters = 2
	r, err := Run(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	if r.Result != Success || r.Profiles[0].Statistics.Passed != len(Catalog()) {
		t.Fatalf("unexpected report: %+v", r)
	}
	if err = ValidateReport(r, true); err != nil {
		t.Fatal(err)
	}
	assertReadOnly(t, k, c)
	if len(o.ReportFormats) != 0 || o.Implementation.Mode != "default" {
		t.Fatal("options were mutated")
	}
}

func TestUnitReadOnlyFailuresAndScope(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Options, *kubefake.Clientset, *cpfake.Clientset)
		id     string
		out    Outcome
		result Result
	}{
		{
			"missing API",
			func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) { k.Resources = nil },
			CheckAPIAvailability,
			Failed,
			Failure,
		},
		{"cluster scoped API", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			k.Resources[0].APIResources[0].Namespaced = false
		}, CheckNamespaced, Failed, Failure},
		{"forbidden inventory", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			denyProfileList(c)
		}, CheckRepresentation, Unknown, Undetermined},
		{"wrong manager", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			o.ClusterManager = testOther
		}, CheckRepresentation, Failed, Failure},
		{"count mismatch", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			o.ExpectedClusters = 2
		}, CheckRepresentation, Failed, Failure},
		{"unknown API selection", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			o.APIs = []string{"typo"}
		}, CheckAPIAvailability, Unknown, Undetermined},
		{"no tests", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			o.RunMode = Development
			o.TestFilter = "NoSuchLabel"
		}, CheckAPIAvailability, Skipped, Undetermined},
		{"skip required", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			o.RunMode = Development
			o.TestFilter = OptionalLabel
		}, CheckAPIAvailability, Skipped, Partial},
		{"submission filter", func(o *Options, k *kubefake.Clientset, c *cpfake.Clientset) {
			o.TestFilter = RequiredLabel
		}, CheckAPIAvailability, Unknown, Undetermined},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			tc.change(&o, k, c)
			r, err := Run(context.Background(), o)
			if err == nil || r.Result != tc.result || findResult(t, r, tc.id).Outcome != tc.out {
				t.Fatalf("result=%s err=%v check=%+v", r.Result, err, findResult(t, r, tc.id))
			}
		})
	}
	o, _, _ := sampleOptions()
	r, err := Run(context.Background(), o)
	if err == nil || r.Result != Failure {
		t.Fatalf("empty inventory passed: %+v %v", r, err)
	}
}

func TestUnitNamespaceRBAC(t *testing.T) {
	o, k, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	k.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(
			schema.GroupResource{Resource: "namespaces"},
			testInventory,
			errors.New("denied"),
		)
	})
	if _, err := Run(context.Background(), o); err != nil {
		t.Fatal(err)
	}
}

func TestUnitConditionalAndClaimedRequirements(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mutate   func(*cp.ClusterProfile)
		features []string
		result   Result
		id       string
		out      Outcome
	}{
		{
			"optional label absent",
			func(p *cp.ClusterProfile) { delete(p.Labels, cp.LabelClusterManagerKey) },
			nil,
			Success,
			CheckManagerPresence,
			NotSupported,
		},
		{
			"conditional label invalid",
			func(p *cp.ClusterProfile) { p.Labels[cp.LabelClusterManagerKey] = "wrong" },
			nil,
			Failure,
			CheckManagerValue,
			Failed,
		},
		{
			"empty ID",
			func(p *cp.ClusterProfile) { p.Labels[cp.LabelInventoryMemberIDKey] = "" },
			nil,
			Failure,
			CheckMemberIDValue,
			Failed,
		},
		{
			"unclaimed recommendation",
			func(p *cp.ClusterProfile) { delete(p.Labels, cp.LabelInventoryMemberIDKey) },
			nil,
			Success,
			CheckMemberIDPresence,
			Failed,
		},
		{
			"claimed missing ID",
			func(p *cp.ClusterProfile) { delete(p.Labels, cp.LabelInventoryMemberIDKey) },
			[]string{InventoryMemberID},
			Failure,
			CheckMemberIDPresence,
			Failed,
		},
		{
			"claimed missing version",
			func(p *cp.ClusterProfile) { p.Status.Version.Kubernetes = "" },
			[]string{KubernetesVersion},
			Failure,
			CheckVersionPresence,
			NotSupported,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := sampleProfile("a", testInventory, "id-a")
			tc.mutate(p)
			o, _, _ := sampleOptions(p)
			o.SupportedFeatures = tc.features
			r, err := Run(context.Background(), o)
			if r.Result != tc.result || findResult(t, r, tc.id).Outcome != tc.out ||
				(err == nil) != (tc.result == Success) {
				t.Fatalf("result=%s err=%v check=%+v", r.Result, err, findResult(t, r, tc.id))
			}
		})
	}
}

func TestUnitInventoryWideUniqueness(t *testing.T) {
	for _, tc := range []struct {
		name     string
		profiles []runtime.Object
		want     Outcome
	}{
		{
			"duplicates across managers",
			[]runtime.Object{
				sampleProfile("a", testInventory, "same"),
				func() runtime.Object {
					p := sampleProfile("b", testInventory, "same")
					p.Spec.ClusterManager.Name = testOther
					p.Labels[cp.LabelClusterManagerKey] = testOther
					return p
				}(),
			},
			Failed,
		},
		{
			"duplicate despite missing ID",
			[]runtime.Object{
				sampleProfile("a", testInventory, "same"),
				sampleProfile("b", testInventory, "same"),
				sampleProfile("c", testInventory, ""),
			},
			Failed,
		},
		{
			"missing ID",
			[]runtime.Object{sampleProfile("a", testInventory, "id-a"), sampleProfile("b", testInventory, "")},
			Skipped,
		},
		{
			"other inventory",
			[]runtime.Object{sampleProfile("a", testInventory, "same"), sampleProfile("b", testOther, "same")},
			Passed,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, _ := sampleOptions(tc.profiles...)
			o.RunMode = Development
			o.SupportedFeatures = nil
			r, _ := Run(context.Background(), o)
			if got := findResult(t, r, InventoryMemberUniqueness); got.Outcome != tc.want {
				t.Fatalf("%+v", got)
			}
		})
	}
}

func TestUnitCancelledObservation(t *testing.T) {
	o, _, c := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	c.PrependReactor(
		"list",
		testProfileResource,
		func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, context.Canceled },
	)
	r, err := Run(context.Background(), o)
	if !errors.Is(err, context.Canceled) || r.Result != Undetermined {
		t.Fatalf("%s %v", r.Result, err)
	}
}

type observationResult struct {
	report ConformanceReport
	err    error
}

func startObservation(ctx context.Context, o Options) <-chan observationResult {
	done := make(chan observationResult, 1)
	go func() {
		r, err := Run(ctx, o)
		done <- observationResult{report: r, err: err}
	}()
	return done
}

func waitObservation(t *testing.T, done <-chan observationResult) observationResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("observation did not stop")
		return observationResult{}
	}
}

func observationServer(t *testing.T, intercept func(http.ResponseWriter, *http.Request) bool) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(observationHandler(t, intercept))
	t.Cleanup(server.Close)
	return server
}

func observationHandler(t *testing.T, intercept func(http.ResponseWriter, *http.Request) bool) http.Handler {
	t.Helper()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if intercept(w, r) {
			return
		}
		var body any
		switch r.URL.Path {
		case testVersionPath:
			body = &version.Info{GitVersion: testVersion}
		case "/api/v1/namespaces/" + testInventory:
			body = &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: testInventory}}
		case "/apis/" + cp.GroupVersion.String():
			body = &metav1.APIResourceList{
				GroupVersion: cp.GroupVersion.String(),
				APIResources: []metav1.APIResource{{Name: testProfileResource, Kind: cp.ClusterProfileKind, Namespaced: true}},
			}
		case "/apis/" + cp.GroupVersion.String() + "/namespaces/" + testInventory + "/clusterprofiles":
			body = &cp.ClusterProfileList{
				Items: []cp.ClusterProfile{*sampleProfile("a", testInventory, "id-a")},
			}
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(body); err != nil && r.Context().Err() == nil {
			t.Error(err)
		}
	})
}

func TestUnitRunPreservesContextErrors(t *testing.T) {
	o, _, _ := sampleOptions()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Run(ctx, o); err != context.Canceled {
		t.Fatalf("expected context.Canceled, got %T: %v", err, err)
	}
	ctx, cancel = context.WithDeadline(context.Background(), time.Unix(0, 0))
	defer cancel()
	if _, err := Run(ctx, o); err != context.DeadlineExceeded {
		t.Fatalf("expected context.DeadlineExceeded, got %T: %v", err, err)
	}
	cause := errors.New("caller deadline expired")
	ctx, cancel = context.WithDeadlineCause(t.Context(), time.Unix(0, 0), cause)
	defer cancel()
	r, err := Run(ctx, o)
	if !errors.Is(err, cause) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("lost caller deadline cause: %v", err)
	}
	if WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
		t.Error("a deadline before observation produced a writable report")
	}
	reports, err := RunAll(ctx, o)
	if len(reports) != 0 || !errors.Is(err, cause) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline before observation returned %d reports, err=%v", len(reports), err)
	}
}

func TestUnitCancellationDuringReportSetup(t *testing.T) {
	// Cancel during catalog lookup, after connection setup but before
	// the first discovery call. Avoid relying on a short wall-clock timeout.
	cancelAtDigest := func(t *testing.T, i int) context.Context {
		ctx, cancel := context.WithCancel(t.Context())
		digest := registry[i].digest
		t.Cleanup(func() {
			registry[i].digest = digest
			cancel()
		})
		registry[i].digest = func() string {
			cancel()
			return digest()
		}
		return ctx
	}
	t.Run("single profile", func(t *testing.T) {
		o, k, c := sampleOptions()
		r, err := Run(cancelAtDigest(t, 0), o)
		if !errors.Is(err, context.Canceled) || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
			t.Fatalf("expected cancellation before observation: %v", err)
		}
		if WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
			t.Fatal("cancellation before discovery produced a writable report")
		}
	})
	t.Run("first profile", func(t *testing.T) {
		o, k, c := decisionOptions(t)
		o.APIs, o.ReportPerAPI = []string{ClusterProfileAPI, PlacementDecisionAPI}, true
		reports, err := RunAll(cancelAtDigest(t, 0), o)
		if reports != nil || !errors.Is(err, context.Canceled) || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
			t.Fatalf("expected cancellation without reports, got %d reports and %v", len(reports), err)
		}
	})
	t.Run("second profile", func(t *testing.T) {
		o, _, _ := decisionOptions(t)
		o.APIs, o.ReportPerAPI = []string{ClusterProfileAPI, PlacementDecisionAPI}, true
		reports, err := RunAll(cancelAtDigest(t, 1), o)
		if !errors.Is(err, context.Canceled) || len(reports) != 2 || reports[0].Result != Success ||
			reports[1].Result != Undetermined || reports[1].Profiles[0].API != PlacementDecisionAPI {
			t.Fatalf("lost a completed result or a pending profile: %d reports, %v", len(reports), err)
		}
	})
}

func TestUnitListTransportTimeoutPreservesCause(t *testing.T) {
	o, _, c := sampleOptions()
	c.PrependReactor("list", testProfileResource, func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, &url.Error{Op: "Get", Err: fmt.Errorf("read inventory: %w", os.ErrDeadlineExceeded)}
	})
	r, err := Run(t.Context(), o)
	if !errors.Is(err, os.ErrDeadlineExceeded) || !errors.Is(err, context.DeadlineExceeded) ||
		!strings.Contains(strings.Join(r.Errors, " "), "read inventory") {
		t.Fatalf("lost transport timeout: %v, %v", err, r.Errors)
	}
}

func TestUnitListServerTimeoutPreservesCause(t *testing.T) {
	for _, timeout := range []error{
		apierrors.NewTimeoutError("inventory timed out", 0),
		apierrors.NewServerTimeout(corev1.Resource(testProfileResource), "list", 0),
	} {
		o, _, c := sampleOptions()
		c.PrependReactor("list", testProfileResource, func(clienttesting.Action) (bool, runtime.Object, error) {
			return true, nil, timeout
		})
		r, err := Run(t.Context(), o)
		if !errors.Is(err, timeout) || !errors.Is(err, context.DeadlineExceeded) ||
			findResult(t, r, CheckAPIAvailability).Outcome != Unknown {
			t.Errorf("lost Kubernetes timeout %v: %v, %v", timeout, err, r.Errors)
		}
	}
}

func TestUnitSecondProfilePreservesListTimeout(t *testing.T) {
	for _, tc := range []struct {
		resource, check string
	}{
		{cp.PlacementDecisionSchemeGroupVersionResource.Resource, CheckPlacementDecisionAPIAvailability},
		{testProfileResource, CheckReferenceResolution},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			d := sampleDecision("d", testScheduler)
			d.Decisions[0].ClusterProfileRef.Namespace = testOther
			o, _, c := decisionOptions(t, d)
			o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
			o.ReportPerAPI = true
			c.PrependReactor("list", tc.resource, func(a clienttesting.Action) (bool, runtime.Object, error) {
				if a.GetNamespace() != testInventory {
					return true, nil, context.DeadlineExceeded
				}
				return false, nil, nil
			})
			reports, err := RunAll(context.Background(), o)
			if len(reports) != 2 || reports[0].Result != Success || reports[1].Result != Undetermined ||
				!errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), PlacementDecisionProducerProfile) {
				t.Fatalf("got %d reports, err=%v", len(reports), err)
			}
			if tc.check == CheckReferenceResolution && !strings.Contains(err.Error(), testOther) {
				t.Fatalf("missing reference namespace: %v", err)
			}
			if got := findResult(t, reports[1], tc.check); got.Outcome != Unknown {
				t.Fatalf("lost check diagnostics: %+v", got)
			}
			if got := findResult(t, reports[1], CheckPlacementDecisionNamespaced); got.Outcome != Passed {
				t.Fatalf("lost completed discovery: %+v", got)
			}
		})
	}
}

func TestUnitReferenceLookupsRetainIndependentFailures(t *testing.T) {
	d := sampleDecision("d", testScheduler)
	d.Decisions = nil
	for _, ns := range []string{"denied", "missing", "slow", "stopped", "unused-a", "unused-b"} {
		d.Decisions = append(d.Decisions, cp.ClusterDecision{
			ClusterProfileRef: cp.ClusterProfileReference{Namespace: ns, Name: "one"},
		})
	}
	o, _, c := decisionOptions(t, d)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := errors.New("caller aborted lookup")
	c.PrependReactor("list", testProfileResource, func(a clienttesting.Action) (bool, runtime.Object, error) {
		switch a.GetNamespace() {
		case "denied":
			return true, nil, errors.New("access denied")
		case "slow":
			return true, nil, os.ErrDeadlineExceeded
		case "stopped":
			cancel(cause)
			return true, nil, cause
		default:
			return false, nil, nil
		}
	})
	r, err := Run(ctx, o)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, os.ErrDeadlineExceeded) ||
		!errors.Is(err, context.Canceled) || !errors.Is(err, cause) || strings.Contains(err.Error(), "denied") {
		t.Fatalf("lost reference lookup error: %v", err)
	}
	if !strings.Contains(err.Error(), "skipped 2") || strings.Contains(err.Error(), "unused-") {
		t.Fatalf("unattempted namespaces should be summarized: %v", err)
	}
	check := findResult(t, r, CheckReferenceResolution)
	if check.Outcome != Failed || !strings.Contains(check.Message, "missing/one") ||
		!strings.Contains(check.Message, "access denied") || !strings.Contains(check.Message, "slow") ||
		!strings.Contains(check.Message, cause.Error()) ||
		strings.Contains(check.Message, "unused-") {
		t.Fatalf("lost reference evidence: %v", check)
	}
}

func TestUnitRateLimitedLookupDoesNotHideMissingReference(t *testing.T) {
	d := decisionSlice(0, "a", "missing")
	d.Decisions[0].ClusterProfileRef.Namespace = "first"
	o, _, c := decisionOptions(t, d)
	c.PrependReactor("list", testProfileResource, func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.GetNamespace() == "first" {
			return true, nil, errors.New("rate: Wait(n=1) would exceed context deadline")
		}
		return false, nil, nil
	})
	r, err := Run(t.Context(), o)
	got := findResult(t, r, CheckReferenceResolution)
	if !errors.Is(err, context.DeadlineExceeded) || got.Outcome != Failed ||
		!strings.Contains(got.Message, "first") || !strings.Contains(got.Message, "inventory/missing") {
		t.Fatalf("lost rate limit or missing reference: %+v, err=%v", got, err)
	}
}

func TestUnitReferenceLookupCannotWaitPastDeadline(t *testing.T) {
	o, _, _ := decisionOptions(t)
	server := observationServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		w.Header().Set("Content-Type", "application/json")
		list := cp.PlacementDecisionList{Items: []cp.PlacementDecision{*sampleDecision("d", testScheduler)}}
		if err := json.NewEncoder(w).Encode(list); err != nil {
			t.Error(err)
		}
		return true
	})
	// Only the decision list fits in the burst. The client must refuse the
	// reference lookup before the run deadline actually expires.
	o.Config = &rest.Config{Host: server.URL, QPS: 0.01, Burst: 1}
	o.ClusterInventory = nil
	o.Timeout = 5 * time.Second
	r, err := Run(context.Background(), o)
	if !errors.Is(err, context.DeadlineExceeded) || findResult(t, r, CheckReferenceResolution).Outcome != Unknown {
		t.Fatalf("expected a reference lookup timeout, got %v", err)
	}
}

func TestUnitRetryCannotWaitPastDeadline(t *testing.T) {
	o, _, _ := sampleOptions()
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool {
		// An EOF causes client-go to retry the list. The retry cannot
		// obtain another token before the deadline.
		panic(http.ErrAbortHandler)
	})
	o.Config = &rest.Config{Host: server.URL, QPS: 0.01, Burst: 1}
	o.ClusterInventory = nil
	o.Timeout = 5 * time.Second
	r, err := Run(context.Background(), o)
	if !errors.Is(err, context.DeadlineExceeded) || findResult(t, r, CheckAPIAvailability).Outcome != Unknown {
		t.Fatalf("lost deadline on retry: %v, %v", err, findResult(t, r, CheckAPIAvailability))
	}
}

func TestUnitVersionRequestTimeoutRetainsChecks(t *testing.T) {
	for _, mode := range []string{Development, Submission} {
		t.Run(mode, func(t *testing.T) {
			o, k, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			o.RunMode = mode
			k.PrependReactor("get", "version", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, context.DeadlineExceeded
			})
			r, err := Run(context.Background(), o)
			if r.Environment.KubernetesVersion != "" || r.Profiles[0].Result != Success {
				t.Fatalf("version lookup prevented observation: %v", err)
			}
			if mode == Development && err != nil || mode == Submission && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestUnitCompletedVersionSurvivesLateCancellation(t *testing.T) {
	o, _, _ := sampleOptions()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		if req.URL.Path != testVersionPath {
			t.Fatalf("unexpected request to %s", req.URL.Path)
		}
		cancel()
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"gitVersion":"v1.35.0"}`)),
		}, nil
	})
	k, err := kubernetes.NewForConfigAndClient(&rest.Config{Host: "https://hub.example"}, client)
	if err != nil {
		t.Fatal(err)
	}
	o.Kubernetes = k
	r, err := Run(ctx, o)
	if !errors.Is(err, context.Canceled) || r.Environment.KubernetesVersion != testVersion {
		t.Fatalf("completed version=%q, err=%v", r.Environment.KubernetesVersion, err)
	}
}

func TestUnitCompletedListSurvivesLateCancellation(t *testing.T) {
	o, _, c := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c.PrependReactor("list", testProfileResource, func(clienttesting.Action) (bool, runtime.Object, error) {
		cancel()
		return false, nil, nil
	})
	if r, err := Run(ctx, o); err != nil || r.Result != Success {
		t.Fatalf("completed observation: result=%s err=%v", r.Result, err)
	}
}

func TestUnitCompletedAPIErrorSurvivesLateCancellation(t *testing.T) {
	o, k, _ := sampleOptions()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	k.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
		cancel()
		return true, nil, apierrors.NewNotFound(corev1.Resource("namespaces"), testInventory)
	})
	r, err := Run(ctx, o)
	if !apierrors.IsNotFound(err) || len(r.Errors) == 0 || !strings.Contains(r.Errors[0], testInventory) {
		t.Fatalf("lost completed namespace error: %v, %v", err, r.Errors)
	}
}

func TestUnitListErrorPreservesConcurrentCancellation(t *testing.T) {
	for _, rejection := range []error{
		apierrors.NewUnauthorized("credential expired"),
		apierrors.NewForbidden(corev1.Resource(testProfileResource), "", errors.New("access denied")),
		apierrors.NewNotFound(corev1.Resource(testProfileResource), "missing"),
		errors.New("list interrupted"),
	} {
		o, _, c := sampleOptions()
		ctx, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("caller stopped observation")
		c.PrependReactor("list", testProfileResource, func(clienttesting.Action) (bool, runtime.Object, error) {
			cancel(cause)
			return true, nil, rejection
		})
		reports, err := RunAll(ctx, o)
		cancel(nil)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, cause) || !errors.Is(err, rejection) ||
			len(reports) != 1 || !strings.Contains(strings.Join(reports[0].Errors, " "), rejection.Error()) {
			t.Errorf("lost cancellation or %v: %v", rejection, err)
		}
	}
}

func TestUnitCancellationCauseIsNotADiscoveryResponse(t *testing.T) {
	missing := apierrors.NewNotFound(corev1.Resource("pods"), "other")
	for _, cause := range []error{
		missing, errors.Join(context.Canceled, missing), os.ErrDeadlineExceeded,
		apierrors.NewTimeoutError("unrelated request timed out", 0),
		errors.New("rate: Wait(n=1) would exceed context deadline"),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			o, _, _ := sampleOptions()
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			server := observationServer(t, func(_ http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/apis/"+cp.GroupVersion.String() {
					return false
				}
				cancel(cause)
				<-r.Context().Done()
				return true
			})
			o.Kubernetes, o.ClusterInventory, o.Config = nil, nil, &rest.Config{Host: server.URL}
			r, err := Run(ctx, o)
			if !errors.Is(err, context.Canceled) || !errors.Is(err, cause) ||
				findResult(t, r, CheckAPIAvailability).Outcome != Unknown || r.Result != Undetermined ||
				errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("caller cancellation was mistaken for a discovery failure: %s, %v", r.Result, err)
			}
		})
	}
}

func TestUnitInjectedDiscoveryResultAfterCancellationIsIgnored(t *testing.T) {
	o, k, _ := sampleOptions()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := errors.New("stop discovery")
	missing := apierrors.NewNotFound(corev1.Resource("apis"), cp.GroupVersion.String())
	k.PrependReactor("get", "resource", func(clienttesting.Action) (bool, runtime.Object, error) {
		cancel(cause)
		return true, nil, missing
	})
	r, err := Run(ctx, o)
	if !errors.Is(err, cause) || !errors.Is(err, context.Canceled) || errors.Is(err, missing) ||
		findResult(t, r, CheckAPIAvailability).Outcome != Unknown || r.Result != Undetermined {
		t.Fatalf("late discovery result changed the canceled observation: %s, %v", r.Result, err)
	}
}

func TestUnitDiscoveryFailureSurvivesCancellation(t *testing.T) {
	missing := apierrors.NewNotFound(corev1.Resource("apis"), cp.GroupVersion.String())
	for _, cause := range []error{context.Canceled, apierrors.NewNotFound(corev1.Resource("pods"), "other")} {
		t.Run(cause.Error(), func(t *testing.T) {
			o, _, _ := sampleOptions()
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			server := observationServer(t, func(http.ResponseWriter, *http.Request) bool { return false })
			client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
				if req.URL.Path != "/apis/"+cp.GroupVersion.String() {
					return server.Client().Transport.RoundTrip(req)
				}
				cancel(cause)
				return nil, errors.Join(cause, missing)
			})
			o.Kubernetes, o.ClusterInventory = nil, nil
			o.Config = &rest.Config{Host: server.URL, Transport: client.Transport}
			r, err := Run(ctx, o)
			if !errors.Is(err, cause) || !errors.Is(err, missing) || !errors.Is(err, context.Canceled) ||
				findResult(t, r, CheckAPIAvailability).Outcome != Failed || r.Result != Failure ||
				!strings.Contains(err.Error(), "conformance result: failure") {
				t.Fatalf("lost discovery failure: %s, %v", r.Result, err)
			}
		})
	}
}

func TestUnitRunConformanceWritesReportBeforeTestDeadline(t *testing.T) {
	server := observationServer(t, func(_ http.ResponseWriter, r *http.Request) bool {
		<-r.Context().Done()
		return true
	})
	dir := t.TempDir()
	config := filepath.Join(dir, "config")
	data := `apiVersion: v1
kind: Config
current-context: local
contexts:
- name: local
  context: {cluster: local}
clusters:
- name: local
  cluster: {server: "` + server.URL + `"}
`
	if err := os.WriteFile(config, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	// Exercise the real test deadline in a child so a timeout cannot
	// terminate the rest of the unit suite.
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestConformance$", "-test.timeout=5s",
		"--timeout=15s", "--kubeconfig="+config, "--namespace="+testInventory, "--report-dir="+dir, "--report-format=yaml")
	if output, err := cmd.CombinedOutput(); err == nil || bytes.Contains(output, []byte("panic:")) {
		t.Fatalf("expected a failed observation without a panic: %v, %s", err, output)
	}
	r, err := ReadReport(filepath.Join(dir, "report.yaml"))
	if err != nil || len(r.Errors) == 0 || !strings.Contains(r.Errors[0], context.DeadlineExceeded.Error()) {
		t.Fatalf("expected a timeout report, got %v, %v", r.Errors, err)
	}
}

func TestUnitCLIRejectsTimeoutBeforeObservation(t *testing.T) {
	o, k, c := sampleOptions()
	o.ReportDirectory = t.TempDir()
	// Injected clients need no setup, so the expired deadline reaches the
	// output checks without a client initialization error.
	cause := errors.New("test deadline")
	ctx, cancel := context.WithDeadlineCause(t.Context(), time.Unix(0, 0), cause)
	defer cancel()
	reports, err := runAll(ctx, defaults(o), true)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, cause) ||
		len(reports) != 0 || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
		t.Fatalf("timeout before observation produced %d reports, err=%v", len(reports), err)
	}
}

func TestUnitRunAllSharesObservationDeadline(t *testing.T) {
	var requests atomic.Int32
	server := observationServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		requests.Add(1)
		<-r.Context().Done()
		return true
	})
	o, _, _ := decisionOptions(t)
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.ReportPerAPI = true
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{Host: server.URL}
	o.Timeout = time.Second
	reports, err := RunAll(context.Background(), o)
	if !errors.Is(err, context.DeadlineExceeded) || len(reports) != 2 {
		t.Fatalf("got %d reports and err=%v", len(reports), err)
	}
	msg := err.Error()
	if !strings.Contains(msg, ProducerProfile) || !strings.Contains(msg, PlacementDecisionProducerProfile) {
		t.Fatalf("missing profile names in combined error: %v", err)
	}
	if n := requests.Load(); n != 1 {
		t.Fatalf("got %d requests, want only the first discovery request", n)
	}
}

func TestUnitRunAllRejectsAmbiguousOutput(t *testing.T) {
	for _, tc := range []struct {
		name           string
		apis, profiles []string
		perAPI         bool
	}{
		{"unknown API", []string{"typo"}, nil, true},
		{"unknown profile", []string{PlacementDecisionAPI}, []string{"typo"}, true},
		{"mismatched selection", []string{PlacementDecisionAPI}, []string{ProducerProfile}, true},
		{"shared path", []string{ClusterProfileAPI, PlacementDecisionAPI}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := decisionOptions(t)
			o.APIs, o.Profiles, o.ReportPerAPI = tc.apis, tc.profiles, tc.perAPI
			reports, err := RunAll(context.Background(), o)
			if err == nil || len(reports) != 0 || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatalf("unexpected observation or output: %d reports, err=%v", len(reports), err)
			}
		})
	}
}

func TestUnitRunAllRejectsInvalidOptionsBeforeObservation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Options)
	}{
		{"feature typo", func(o *Options) { o.SupportedFeatures = []string{"OrderedDecisionSlice"} }},
		{"invalid timeout", func(o *Options) { o.Timeout = -time.Second }},
		{"submission filter", func(o *Options) { o.TestFilter = RequiredLabel }},
		{"invalid filter", func(o *Options) { o.RunMode, o.TestFilter = Development, "(" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := decisionOptions(t)
			tc.change(&o)
			reports, err := RunAll(context.Background(), o)
			if err == nil || len(reports) != 0 || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatalf("unexpected observation or output: %d reports, err=%v", len(reports), err)
			}
		})
	}
}

func TestUnitInvalidSubmissionMetadataCannotReplaceReports(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Options)
	}{
		{"short revision", func(o *Options) { o.Implementation.Revision = "abc123" }},
		{"dirty suite", func(o *Options) { o.Suite.Dirty = true }},
		{"missing contact", func(o *Options) { o.Implementation.Contact = nil }},
		{"missing host", func(o *Options) { o.Implementation.URL = "https://:8443" }},
		{"invalid port", func(o *Options) { o.Implementation.Reproduction = "https://[::1]:65536/run" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := decisionOptions(t)
			tc.change(&o)
			r, err := Run(context.Background(), o)
			if err == nil || r.Result != Undetermined || len(r.Errors) == 0 {
				t.Fatalf("missing diagnostic for invalid submission: result=%s err=%v", r.Result, err)
			}
			for _, perAPI := range []bool{false, true} {
				if err := WriteReports(t.TempDir(), []string{ReportFormatYAML}, perAPI, r); err == nil {
					t.Errorf("wrote invalid submission, perAPI=%v", perAPI)
				}
			}
			o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
			o.ReportPerAPI = true
			reports, err := RunAll(context.Background(), o)
			if err == nil || len(reports) != 0 || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatalf("unexpected observation or output: %d reports, err=%v", len(reports), err)
			}
		})
	}
}

func TestUnitFilteredSetupFailureRetainsSkippedChecks(t *testing.T) {
	o, _, _ := sampleOptions()
	o.RunMode, o.TestFilter, o.Namespace = Development, CheckNamespaced, "missing"
	r, err := Run(context.Background(), o)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected a missing namespace, got %v", err)
	}
	stats := r.Profiles[0].Statistics
	if findResult(t, r, CheckNamespaced).Outcome != Unknown || stats.Unknown != 1 ||
		findResult(t, r, CheckAPIAvailability).Outcome != Skipped || stats.Skipped != len(catalog)-1 {
		t.Fatalf("setup failure affected excluded checks: %+v", r.Profiles[0])
	}
}

func TestUnitRunAllValidatesEveryMatchingProfileBeforeObservation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Options)
	}{
		{"inventory missing", func(o *Options) { o.Namespace = "" }},
		{"decision namespace missing", func(o *Options) { o.DecisionNamespace = "" }},
		{"negative count", func(o *Options) { o.ExpectedClusters = -1 }},
		{"invalid inventory name", func(o *Options) { o.Namespace = "bad/name" }},
		{"invalid decision namespace", func(o *Options) { o.DecisionNamespace = "Not a namespace" }},
		{"blank scheduler", func(o *Options) { o.SchedulerName = "  " }},
		{"blank manager", func(o *Options) { o.ClusterManager = "  " }},
		{"blank inventory", func(o *Options) { o.Namespace = "  " }},
		{"single profile without namespace", func(o *Options) {
			o.APIs, o.DecisionNamespace = []string{PlacementDecisionAPI}, "  "
		}},
		{"single profile without checks", func(o *Options) {
			o.APIs, o.RunMode, o.TestFilter = nil, Development, "NoSuchCheck"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := decisionOptions(t)
			o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
			o.ReportPerAPI = true
			tc.change(&o)
			reports, err := RunAll(context.Background(), o)
			if err == nil || len(reports) != 0 || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatalf("unexpected observation or output: %d reports, err=%v", len(reports), err)
			}
		})
	}
}

func TestUnitDiscoveryErrorDoesNotImplyAListRequest(t *testing.T) {
	o, k, c := decisionOptions(t, decisionSlice(0, "a"))
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.ReportPerAPI = true
	k.PrependReactor("get", "resource", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("discovery denied")
	})
	rs, _ := RunAll(t.Context(), o)
	if len(rs) != 2 || len(c.Actions()) != 0 {
		t.Fatalf("reports=%d, requests=%v", len(rs), c.Actions())
	}
	for i, id := range []string{CheckRepresentation, CheckReferenceResolution} {
		got := findResult(t, rs[i], id)
		if got.Outcome != Unknown || !strings.Contains(got.Message, "discovery denied") ||
			strings.Contains(got.Message, "Cannot list") {
			t.Errorf("misleading error for %s: %+v", id, got)
		}
	}
}

func TestUnitCancellationBeforeListStopsObjectChecks(t *testing.T) {
	for _, tc := range []struct{ api, check string }{
		{ClusterProfileAPI, CheckRepresentation},
		{PlacementDecisionAPI, CheckDecisionKeyCorrelation},
	} {
		t.Run(tc.api, func(t *testing.T) {
			o, k, c := decisionOptions(t, sampleDecision("d", testScheduler))
			o.RunMode, o.APIs, o.TestFilter = Development, []string{tc.api}, tc.check
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			cause := errors.New("stop after namespace")
			k.PrependReactor("get", "namespaces", func(clienttesting.Action) (bool, runtime.Object, error) {
				cancel(cause)
				return false, nil, nil
			})
			r, err := Run(ctx, o)
			if !errors.Is(err, context.Canceled) || !errors.Is(err, cause) || len(c.Actions()) != 0 ||
				findResult(t, r, tc.check).Outcome != Unknown {
				t.Fatalf("result=%s, calls=%d, err=%v", r.Result, len(c.Actions()), err)
			}
		})
	}
}

func TestUnitFilteredChecksSkipUnneededRequests(t *testing.T) {
	for _, tc := range []struct {
		api, check string
		lists      int
		discovery  bool
	}{
		{ClusterProfileAPI, CheckNamespaced, 0, true},
		{PlacementDecisionAPI, CheckPlacementDecisionNamespaced, 0, true},
		{PlacementDecisionAPI, CheckDecisionKeyCorrelation, 1, false},
		{ClusterProfileAPI, CheckRepresentation, 1, false},
		{PlacementDecisionAPI, CheckReferenceResolution, 2, false},
	} {
		t.Run(tc.check, func(t *testing.T) {
			o, k, c := decisionOptions(t, sampleDecision("d", testScheduler))
			o.RunMode, o.APIs, o.TestFilter = Development, []string{tc.api}, tc.check
			if !tc.discovery {
				k.PrependReactor("get", "resource", func(clienttesting.Action) (bool, runtime.Object, error) {
					t.Error("discovery attempted for object-only checks")
					return true, nil, errors.New("discovery denied")
				})
			}
			r, _ := Run(t.Context(), o)
			if r.Result != Partial || findResult(t, r, tc.check).Outcome != Passed || len(c.Actions()) != tc.lists {
				t.Fatalf("result=%s, got %d requests, want %d", r.Result, len(c.Actions()), tc.lists)
			}
		})
	}
}

func TestUnitSubmissionReportsVersionLookupFailure(t *testing.T) {
	const message = "version access denied"
	server := observationServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != testVersionPath {
			return false
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		if err := json.NewEncoder(w).Encode(metav1.Status{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"},
			Status:   metav1.StatusFailure, Reason: metav1.StatusReasonForbidden,
			Code: http.StatusForbidden, Message: message,
		}); err != nil {
			t.Error(err)
		}
		return true
	})
	o, _, _ := sampleOptions()
	o.Config, o.Kubernetes, o.ClusterInventory = &rest.Config{Host: server.URL}, nil, nil
	r, err := Run(context.Background(), o)
	if !apierrors.IsForbidden(err) || !strings.Contains(err.Error(), message) ||
		len(r.Errors) == 0 || !strings.Contains(r.Errors[0], message) || r.Profiles[0].Result != Success {
		t.Fatalf("lost version error or completed results: %v, %v", err, r.Errors)
	}
	o.ExpectedClusters = 2
	r, err = Run(t.Context(), o)
	if r.Result != Failure || !apierrors.IsForbidden(err) ||
		!strings.Contains(err.Error(), "conformance result: failure") {
		t.Fatalf("lost concurrent version and conformance failures: %s, %v", r.Result, err)
	}
}

func TestUnitMissingServerVersionSurvivesNamespaceFailure(t *testing.T) {
	server := observationServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == testVersionPath {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("{}"))
		} else {
			http.NotFound(w, r)
		}
		return true
	})
	o, _, _ := sampleOptions()
	o.Config, o.Kubernetes, o.ClusterInventory = &rest.Config{Host: server.URL}, nil, nil
	r, err := Run(t.Context(), o)
	if !apierrors.IsNotFound(err) || !strings.Contains(err.Error(), "gitVersion") ||
		len(r.Errors) != 2 || !strings.Contains(r.Errors[0], "gitVersion") || !strings.Contains(r.Errors[1], testInventory) {
		t.Fatalf("expected both missing version and namespace errors: %v, %v", r.Errors, err)
	}
}

func TestUnitVersionErrorSurvivesLaterObservationFailure(t *testing.T) {
	for _, mode := range []string{Submission, Development} {
		for _, stage := range []string{"namespace", "list"} {
			t.Run(mode+"/"+stage, func(t *testing.T) {
				o, k, c := sampleOptions()
				o.RunMode = mode
				denied := apierrors.NewForbidden(corev1.Resource("version"), "", errors.New("denied version"))
				k.PrependReactor("get", "version", func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, denied
				})
				timeout := func(clienttesting.Action) (bool, runtime.Object, error) {
					return true, nil, context.DeadlineExceeded
				}
				if stage == "namespace" {
					k.PrependReactor("get", "namespaces", timeout)
				} else {
					c.PrependReactor("list", testProfileResource, timeout)
				}
				r, err := Run(t.Context(), o)
				messages := strings.Join(r.Errors, " ")
				wantVersionError := mode == Submission
				if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(messages, context.DeadlineExceeded.Error()) ||
					errors.Is(err, denied) != wantVersionError || strings.Contains(messages, denied.Error()) != wantVersionError {
					t.Fatalf("err=%v report=%v", err, r.Errors)
				}
			})
		}
	}
}

func TestUnitRunAllFiltersAcrossProfiles(t *testing.T) {
	o, _, c := decisionOptions(t, sampleDecision("d", testScheduler))
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.RunMode, o.ReportPerAPI = Development, true
	o.TestFilter = PlacementDecisionAPI
	o.Namespace = ""
	reports, err := RunAll(context.Background(), o)
	if err != nil || len(reports) != 1 || reports[0].Profiles[0].API != PlacementDecisionAPI {
		t.Fatalf("got %d reports, err=%v", len(reports), err)
	}
	o.TestFilter = "NoSuchLabel"
	c.ClearActions()
	if _, err := RunAll(context.Background(), o); err == nil || !strings.Contains(err.Error(), "no checks selected") {
		t.Fatalf("expected no checks selected, got %v", err)
	}
	single := o
	single.APIs = []string{PlacementDecisionAPI}
	for _, ns := range []string{testDecisions, ""} {
		single.DecisionNamespace = ns
		r, err := Run(context.Background(), single)
		if err == nil || !strings.Contains(err.Error(), "no checks selected") ||
			WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
			t.Fatalf("filter without matching checks, namespace %q: %v", ns, err)
		}
	}
	if len(c.Actions()) != 0 {
		t.Fatal("observed resources with no matching checks")
	}
	o.TestFilter = PlacementDecisionAPI
	o.SupportedFeatures = []string{"OrderedDecisionSlice"}
	if reports, err := RunAll(context.Background(), o); err == nil || len(reports) != 0 {
		t.Fatalf("an invalid feature produced %d reports, err=%v", len(reports), err)
	}
}

func TestUnitRunRejectsWritesWithoutASelectedProfile(t *testing.T) {
	for _, tc := range []struct {
		name           string
		apis, profiles []string
	}{
		{"unknown API", []string{"typo"}, nil},
		{"unknown profile", []string{PlacementDecisionAPI}, []string{"typo"}},
		{"mismatch", []string{PlacementDecisionAPI}, []string{ProducerProfile}},
		{"multiple profiles", []string{PlacementDecisionAPI, ClusterProfileAPI}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, _ := decisionOptions(t)
			o.APIs, o.Profiles = tc.apis, tc.profiles
			r, err := Run(context.Background(), o)
			if err == nil || len(r.Profiles) != 1 || r.Result != Undetermined {
				t.Fatalf("expected one diagnostic profile, got %d with err=%v", len(r.Profiles), err)
			}
			if tc.name == "unknown profile" {
				if got := findResult(t, r, CheckPlacementDecisionAPIAvailability); got.Outcome != Unknown {
					t.Fatalf("unexpected PlacementDecision diagnostic: %+v", got)
				}
			}
			dir := t.TempDir()
			for _, perAPI := range []bool{true, false} {
				if err := WriteReports(dir, []string{ReportFormatYAML}, perAPI, r); err == nil {
					t.Errorf("wrote a report without a selected profile, perAPI=%v", perAPI)
				}
			}
		})
	}
}

func TestUnitRunPreservesObservationCancellation(t *testing.T) {
	api := "/apis/" + cp.GroupVersion.String()
	paths := []string{
		testVersionPath,
		"/api/v1/namespaces/" + testInventory,
		api,
		api + "/namespaces/" + testInventory + "/clusterprofiles",
	}
	for _, connection := range []string{"configured", "injected"} {
		for _, path := range paths {
			for _, cause := range []string{"timeout", "cancel", "parent deadline", "custom cause"} {
				t.Run(connection+path+"/"+cause, func(t *testing.T) {
					t.Parallel()
					checkObservationCancellation(t, connection, path, cause)
				})
			}
		}
	}
}

func checkObservationCancellation(t *testing.T, connection, path, cause string) {
	t.Helper()
	entered, stopped, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	server := observationServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != path {
			return false
		}
		select {
		case <-release:
			return false
		default:
		}
		close(entered)
		select {
		case <-r.Context().Done():
			close(stopped)
		case <-release:
		}
		return true
	})
	o, _, _ := sampleOptions()
	cfg := &rest.Config{Host: server.URL, Timeout: 10 * time.Second}
	httpClient := &http.Client{Timeout: cfg.Timeout}
	if connection == "configured" {
		o.Kubernetes, o.ClusterInventory, o.Config = nil, nil, cfg
	} else {
		var err error
		o.Kubernetes, err = kubernetes.NewForConfigAndClient(cfg, httpClient)
		if err != nil {
			t.Fatal(err)
		}
		o.ClusterInventory, err = cpclient.NewForConfigAndClient(cfg, httpClient)
		if err != nil {
			t.Fatal(err)
		}
	}
	o.Timeout = 5 * time.Second
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	abort := errors.New("caller stopped observation")
	switch cause {
	case "timeout":
		o.Timeout = time.Second
	case "parent deadline":
		var deadlineCancel context.CancelFunc
		ctx, deadlineCancel = context.WithTimeout(ctx, time.Second)
		defer deadlineCancel()
	}
	done := startObservation(ctx, o)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("observation request did not start")
	}
	want := context.DeadlineExceeded
	switch cause {
	case "cancel":
		want = context.Canceled
		cancel(nil)
	case "custom cause":
		want = context.Canceled
		cancel(abort)
	}
	result := waitObservation(t, done)
	if cause == "custom cause" && (!errors.Is(result.err, abort) ||
		!strings.Contains(strings.Join(result.report.Errors, " "), abort.Error())) {
		t.Fatalf("lost cancellation cause: err=%v report=%v", result.err, result.report.Errors)
	}
	if !errors.Is(result.err, want) || result.report.Result != Undetermined {
		t.Fatalf("result=%s err=%v", result.report.Result, result.err)
	}
	if strings.HasPrefix(path, "/api/v1/namespaces/") && !strings.Contains(result.err.Error(), testInventory) {
		t.Fatalf("missing namespace in error: %v", result.err)
	}
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("observation HTTP request was not canceled")
	}
	if cfg.Timeout != 10*time.Second || httpClient.Timeout != cfg.Timeout {
		t.Fatal("caller-owned connection settings were changed")
	}
	unblock()
	if _, err := Run(context.Background(), o); err != nil {
		t.Fatalf("connection could not be reused after cancellation: %v", err)
	}
}

func TestUnitRunDiscoverySharesDeadline(t *testing.T) {
	entered, stopped, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	defer close(release)
	server := observationServer(t, func(w http.ResponseWriter, r *http.Request) bool {
		switch r.URL.Path {
		case testVersionPath:
			select {
			case <-time.After(600 * time.Millisecond):
				return false
			case <-r.Context().Done():
				return true
			}
		case "/apis/" + cp.GroupVersion.String():
			close(entered)
			select {
			case <-r.Context().Done():
				close(stopped)
			case <-release:
			}
			return true
		}
		return false
	})
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{Host: server.URL}
	o.Timeout = time.Second
	done := startObservation(context.Background(), o)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("resource discovery did not start")
	}
	select {
	case <-stopped:
	case <-time.After(750 * time.Millisecond):
		t.Fatal("resource discovery received a fresh timeout instead of the remaining run deadline")
	}
	result := waitObservation(t, done)
	if result.err == nil || result.report.Result != Undetermined {
		t.Fatalf("result=%s err=%v", result.report.Result, result.err)
	}
}

func TestUnitClientLookupMustReturn(t *testing.T) {
	for _, stop := range []func(){func() { panic("private data") }, goruntime.Goexit} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		_, err := clientFor(ctx, func() kubernetes.Interface { stop(); return nil })
		cancel()
		if err == nil || !strings.Contains(err.Error(), "client call") || strings.Contains(err.Error(), "private data") {
			t.Fatalf("unexpected client error: %v", err)
		}
	}
	o, _, _ := sampleOptions()
	o.Kubernetes = (*kubefake.Clientset)(nil)
	if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
		t.Fatal("accepted typed nil Kubernetes client")
	}
}

type missingCoreClient struct{ kubernetes.Interface }

func (missingCoreClient) CoreV1() coreclient.CoreV1Interface { return nil }

type missingInventoryClient struct{ cpclient.Interface }

func (missingInventoryClient) ApisV1alpha2() inventoryclient.ApisV1alpha2Interface { return nil }

func TestUnitInjectedClientsRequireValidServer(t *testing.T) {
	client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		t.Errorf("unexpected request to %s", req.URL.Host)
		return nil, errors.New("unexpected request")
	})
	for _, host := range []string{"http://:8080", "https://hub:65536", "https://hub:0", "ftp://hub", "http://user@hub"} {
		cfg := &rest.Config{Host: host}
		k, err := kubernetes.NewForConfigAndClient(cfg, client)
		if err != nil {
			t.Fatal(err)
		}
		c, err := cpclient.NewForConfigAndClient(cfg, client)
		if err != nil {
			t.Fatal(err)
		}
		o, fakeKube, _ := sampleOptions()
		o.Kubernetes = k
		if reports, err := RunAll(t.Context(), o); err == nil || reports != nil {
			t.Errorf("Kubernetes server %q produced %d reports, err=%v", host, len(reports), err)
		}
		o.Kubernetes, o.ClusterInventory = fakeKube, c
		if reports, err := RunAll(t.Context(), o); err == nil || reports != nil || len(fakeKube.Actions()) != 0 {
			t.Errorf("inventory server %q produced %d reports, err=%v", host, len(reports), err)
		}
	}
}

func TestUnitUninitializedRESTClientsFailBeforeObservation(t *testing.T) {
	for _, client := range []rest.Interface{nil, (*rest.RESTClient)(nil), &rest.RESTClient{}} {
		for _, target := range []string{"Kubernetes", "ClusterInventory"} {
			o, k, c := sampleOptions()
			if target == "Kubernetes" {
				o.Kubernetes = kubernetes.New(client)
			} else {
				o.ClusterInventory = cpclient.New(client)
			}
			reports, err := RunAll(t.Context(), o)
			if err == nil || !strings.Contains(err.Error(), target) || reports != nil {
				t.Fatalf("%s with %T REST client: got %d reports, err=%v", target, client, len(reports), err)
			}
			r, err := Run(t.Context(), o)
			if err == nil || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
				t.Fatalf("%s with %T REST client: expected unwritable diagnostics", target, client)
			}
			if len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatalf("%s with %T REST client: observation started", target, client)
			}
		}
	}
}

func TestUnitMissingInjectedClientsReturnErrors(t *testing.T) {
	for _, api := range []string{ClusterProfileAPI, PlacementDecisionAPI} {
		o, k, c := decisionOptions(t, decisionSlice(0, "a"))
		o.APIs = []string{api}
		o.Kubernetes = missingCoreClient{k}
		if _, err := Run(t.Context(), o); err == nil {
			t.Errorf("%s succeeded without a namespace client", api)
		}
		o.Kubernetes, o.ClusterInventory = k, missingInventoryClient{c}
		if _, err := Run(t.Context(), o); err == nil {
			t.Errorf("%s succeeded without an inventory client", api)
		}
	}
}

type delayedDiscoveryClient struct {
	kubernetes.Interface
	entered chan struct{}
	release chan struct{}
}

func (c delayedDiscoveryClient) Discovery() discovery.DiscoveryInterface {
	close(c.entered)
	<-c.release
	return c.Interface.Discovery()
}

func TestUnitCancellationDuringDiscoverySetupReturnsNoReports(t *testing.T) {
	o, k, c := decisionOptions(t)
	o.APIs, o.ReportPerAPI = []string{ClusterProfileAPI, PlacementDecisionAPI}, true
	client := delayedDiscoveryClient{k, make(chan struct{}), make(chan struct{})}
	o.Kubernetes = client
	defer close(client.release)
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	cause := errors.New("canceled while obtaining discovery client")
	done := make(chan error, 1)
	go func() {
		reports, err := RunAll(ctx, o)
		if reports != nil {
			err = fmt.Errorf("received %d writable reports", len(reports))
		}
		done <- err
	}()
	select {
	case <-client.entered:
		cancel(cause)
	case err := <-done:
		t.Fatalf("unexpected setup failure: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("discovery client setup did not start")
	}
	select {
	case err := <-done:
		if !errors.Is(err, cause) || !errors.Is(err, context.Canceled) || len(k.Actions()) != 0 || len(c.Actions()) != 0 {
			t.Fatalf("expected cancellation before any observation, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("still waiting for the discovery client after cancellation")
	}
}

func TestUnitRunBlockedFakeDiscovery(t *testing.T) {
	for _, resource := range []string{"version", "resource"} {
		t.Run(resource, func(t *testing.T) {
			o, k, _ := sampleOptions()
			entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			k.PrependReactor("get", resource, func(clienttesting.Action) (bool, runtime.Object, error) {
				close(entered)
				<-release
				defer close(finished)
				return true, nil, context.Canceled
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := startObservation(ctx, o)
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("fake discovery did not start")
			}
			cancel()
			result := waitObservation(t, done)
			if result.err == nil || result.report.Result != Undetermined {
				t.Fatalf("result=%s err=%v", result.report.Result, result.err)
			}
			// Release the context-free call after Run returns, without changing its report.
			before, err := json.Marshal(result.report)
			if err != nil {
				t.Fatal(err)
			}
			unblock()
			select {
			case <-finished:
			case <-time.After(3 * time.Second):
				t.Fatal("fake discovery did not finish after release")
			}
			after, err := json.Marshal(result.report)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("late discovery result changed the returned report")
			}
		})
	}
}

func TestUnitReportRoundTripAndAtomicFailure(t *testing.T) {
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	r, err := Run(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err = WriteReports(dir, []string{ReportFormatHTML, ReportFormatYAML}, true, r); err != nil {
		t.Fatal(err)
	}
	parsed, err := ReadReport(filepath.Join(dir, "report-clusterprofile.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err = ValidateReport(parsed, true); err != nil {
		t.Fatal(err)
	}
	html, err := os.ReadFile(filepath.Join(dir, "report-clusterprofile.html"))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range parsed.Profiles[0].Tests {
		if !strings.Contains(string(html), test.ID) || !strings.Contains(string(html), string(test.Outcome)) {
			t.Fatalf("HTML omits check outcome: %s", test.ID)
		}
	}
	if err = WriteReports(dir, []string{"bad"}, false, r); err == nil {
		t.Fatal("invalid format accepted")
	}
	if err = os.Mkdir(filepath.Join(dir, "report.yaml"), 0755); err != nil {
		t.Fatal(err)
	}
	if err = WriteReports(dir, []string{ReportFormatYAML}, false, r); err == nil {
		t.Fatal("output error ignored")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".conformance-") {
			t.Fatal("temporary output leaked")
		}
	}
}
