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
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/pflag"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/version"
	discoveryfake "k8s.io/client-go/discovery/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	restfake "k8s.io/client-go/rest/fake"
	clienttesting "k8s.io/client-go/testing"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	cp "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	cpclient "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned"
	cpfake "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned/fake"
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

func TestUnitReferenceLookupStopsAtRateLimitDeadline(t *testing.T) {
	d := sampleDecision("d", testScheduler)
	d.Decisions = nil
	for _, ns := range []string{"first", "second", "third"} {
		d.Decisions = append(d.Decisions, cp.ClusterDecision{
			ClusterProfileRef: cp.ClusterProfileReference{Namespace: ns, Name: "member"},
		})
	}
	o, _, c := decisionOptions(t, d)
	calls := 0
	c.PrependReactor("list", testProfileResource, func(clienttesting.Action) (bool, runtime.Object, error) {
		calls++
		return true, nil, errors.New("rate: Wait(n=1) would exceed context deadline")
	})
	r, err := Run(t.Context(), o)
	if calls != 1 || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "skipped 2") ||
		findResult(t, r, CheckReferenceResolution).Outcome != Unknown {
		t.Fatalf("requests=%d, result=%s err=%v", calls, r.Result, err)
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

func TestUnitCustomTransportKeepsCompletedListOnCancellation(t *testing.T) {
	server := httptest.NewTLSServer(observationHandler(t, func(http.ResponseWriter, *http.Request) bool { return false }))
	defer server.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		resp, err := server.Client().Transport.RoundTrip(req)
		if err != nil || !strings.HasSuffix(req.URL.Path, "/clusterprofiles") {
			return resp, err
		}
		data, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, err
		}
		resp.Body = io.NopCloser(bytes.NewReader(data))
		cancel()
		return resp, nil
	})
	o := Options{
		Config:    &rest.Config{Host: server.URL, Transport: client.Transport},
		Namespace: testInventory, ExpectedClusters: 2,
	}
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	o.Config.BearerTokenFile = token
	r, err := Run(ctx, o)
	if r.Result != Failure || len(r.Environment.ObservedProfiles) != 1 ||
		findResult(t, r, CheckRepresentation).Outcome != Failed {
		t.Fatalf("lost completed inventory mismatch: result=%s err=%v", r.Result, err)
	}
}

func TestUnitFileTokenKeepsCompletedUnauthorizedResponse(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	client := restfake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
		cancel()
		return &http.Response{
			StatusCode: http.StatusUnauthorized,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body: io.NopCloser(strings.NewReader(
				`{"kind":"Status","apiVersion":"v1","status":"Failure","code":401,"message":"expired file token"}`)),
		}, nil
	})
	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{Host: "https://hub.example", Transport: client.Transport, BearerTokenFile: token}
	r, err := Run(ctx, o)
	if !errors.Is(err, context.Canceled) || !strings.Contains(strings.Join(r.Errors, " "), "expired file token") {
		t.Fatalf("lost authentication failure or cancellation: %v, %v", err, r.Errors)
	}
}

func TestUnitUnauthorizedResponseSurvivesBlockedRefresh(t *testing.T) {
	// Simulate the credential wrapper waiting for new credentials after
	// its transport has returned an HTTP 401 to it.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	defer close(release)
	body, writer := io.Pipe()
	defer func() { _ = body.Close() }()
	go func() {
		// Deliver the body after the headers. Cancel only once the client
		// has consumed it, while the refresh is still waiting.
		_, _ = io.WriteString(writer,
			`{"kind":"Status","apiVersion":"v1","status":"Failure","code":401,"message":"expired credential"}`)
		cancel()
		_ = writer.Close()
	}()
	server := restfake.CreateHTTPClient(func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusUnauthorized,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       body,
		}, nil
	})
	inner := authenticatedTransport{RoundTripper: server.Transport, refreshOnUnauthorized: true}
	refresh := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		resp, err := inner.RoundTrip(req)
		<-release
		return resp, err
	})
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{Host: "https://hub.example", Transport: observationTransport{refresh.Transport}}
	result := waitObservation(t, startObservation(ctx, o))
	if !errors.Is(result.err, context.Canceled) ||
		!strings.Contains(strings.Join(result.report.Errors, " "), "expired credential") {
		t.Fatalf("lost rejection during refresh: %v, %v", result.err, result.report.Errors)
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

func TestUnitKubeconfigReadRespectsObservationDeadline(t *testing.T) {
	// Hold the writer open to simulate an unresponsive credential source.
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = write.Close()
		_ = read.Close()
	}()
	path := fmt.Sprintf("/dev/fd/%d", read.Fd())
	if _, err := os.Stat(path); err != nil {
		t.Skip("file descriptors are not available as paths")
	}
	o := Options{Namespace: testInventory, Kubeconfig: path, Timeout: 500 * time.Millisecond}
	result := waitObservation(t, startObservation(t.Context(), o))
	if !errors.Is(result.err, context.DeadlineExceeded) ||
		WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, result.report) == nil {
		t.Fatalf("blocked kubeconfig read produced writable output or lost deadline: %v", result.err)
	}
}

func TestUnitTokenPipeCannotFallBackToInlineToken(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = read.Close() }()
	if err := write.Close(); err != nil {
		t.Fatal(err)
	}
	path := fmt.Sprintf("/dev/fd/%d", read.Fd())
	if _, err := os.Stat(path); err != nil {
		t.Skip("file descriptors are not available as paths")
	}
	var hits atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	o := Options{Namespace: testInventory, Config: &rest.Config{
		Host: server.URL, Transport: server.Client().Transport, BearerToken: "initial", BearerTokenFile: path,
	}}
	if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 || hits.Load() != 0 {
		t.Fatalf("pipe produced %d reports and %d requests: %v", len(reports), hits.Load(), err)
	}
}

func TestUnitCancellationStopsWaitingForClientSetup(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	o, _, _ := sampleOptions()
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Config = &rest.Config{
		Host: "https://hub.example",
		WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
			close(entered)
			<-release
			return rt
		},
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	done := startObservation(ctx, o)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("client setup did not start")
	}
	cause := errors.New("stop setup")
	cancel(cause)
	result := waitObservation(t, done)
	if !errors.Is(result.err, context.Canceled) || !errors.Is(result.err, cause) ||
		WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, result.report) == nil {
		t.Fatalf("incomplete setup produced writable output or lost cancellation: %v", result.err)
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

func TestUnitCancellationStopsWaitingForAuthentication(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	body, writer := io.Pipe()
	defer func() {
		_ = body.Close()
		_ = writer.Close()
	}()
	client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
		close(entered)
		<-release
		req.Header.Set("Authorization", "Bearer late")
		return &http.Response{StatusCode: http.StatusOK, Body: body}, nil
	})
	o, _, _ := sampleOptions()
	// Model a blocked authentication wrapper independently of the HTTP exchange.
	o.Config = &rest.Config{Host: "https://hub.example", Transport: observationTransport{client.Transport}}
	o.Kubernetes, o.ClusterInventory = nil, nil
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := startObservation(ctx, o)
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("authentication did not start")
	}
	cancel()
	result := waitObservation(t, done)
	if !errors.Is(result.err, context.Canceled) || result.report.Result != Undetermined {
		t.Fatalf("lost cancellation: %v, %s", result.err, result.report.Result)
	}
	unblock()
	closed := make(chan error, 1)
	go func() {
		_, err := writer.Write([]byte("late response"))
		closed <- err
	}()
	select {
	case err := <-closed:
		if !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("unexpected late response write: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("late response body was not closed")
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

func TestUnitRunAllRejectsInvalidConnectionBeforeObservation(t *testing.T) {
	o, _, _ := decisionOptions(t)
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.ReportPerAPI = true
	o.Kubernetes, o.ClusterInventory = nil, nil
	o.Kubeconfig = filepath.Join(t.TempDir(), "missing")
	for _, timeout := range []time.Duration{time.Second, time.Nanosecond} {
		o.Timeout = timeout
		// When the budget has already expired the loader may never start.
		setupError := func(err error) bool {
			return errors.Is(err, os.ErrNotExist) || timeout == time.Nanosecond && errors.Is(err, context.DeadlineExceeded)
		}
		if reports, err := RunAll(t.Context(), o); !setupError(err) || len(reports) != 0 {
			t.Fatalf("invalid kubeconfig produced %d reports, err=%v", len(reports), err)
		}
		for _, api := range o.APIs {
			single := o
			single.APIs = []string{api}
			r, err := Run(t.Context(), single)
			if !setupError(err) || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
				t.Fatalf("%s: invalid kubeconfig produced writable diagnostics or lost error: %v", api, err)
			}
		}
	}
}

func TestUnitProfileErrorCannotHideInvalidConnection(t *testing.T) {
	for _, api := range []string{ClusterProfileAPI, PlacementDecisionAPI} {
		o := Options{APIs: []string{api}, Kubeconfig: filepath.Join(t.TempDir(), "missing")}
		r, err := Run(t.Context(), o)
		if !errors.Is(err, os.ErrNotExist) || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
			t.Fatalf("%s: missing namespace hid invalid kubeconfig: %v", api, err)
		}
	}
}

func TestUnitRejectsUnusedConnectionSettings(t *testing.T) {
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool {
		t.Error("conflicting connection settings reached the API")
		return false
	})
	config := &rest.Config{Host: server.URL}
	for _, tc := range []struct {
		name       string
		config     *rest.Config
		args       []string
		injectBoth bool
	}{
		{"config and context", config, []string{"--context=missing"}, false},
		{"config and path", config, []string{"--kubeconfig=missing"}, false},
		{"clients and context", nil, []string{"--context=missing"}, true},
		{"clients and path", nil, []string{"--kubeconfig=missing"}, true},
		{"clients and config", config, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, k, c := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			if !tc.injectBoth {
				o.Kubernetes, o.ClusterInventory = nil, nil
			}
			fs := flag.NewFlagSet("observer", flag.ContinueOnError)
			RegisterFlags(fs, &o)
			if err := fs.Parse(tc.args); err != nil {
				t.Fatal(err)
			}
			o.Config = tc.config
			if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
				t.Fatalf("ignored connection produced %d reports, err=%v", len(reports), err)
			}
			r, err := Run(t.Context(), o)
			if err == nil || WriteReports(t.TempDir(), []string{ReportFormatYAML}, false, r) == nil {
				t.Fatal("ignored connection produced a writable report")
			}
			if len(k.Actions()) != 0 || len(c.Actions()) != 0 {
				t.Fatal("used injected clients despite a conflicting connection")
			}
		})
	}
}

func TestUnitRESTConfigRequiresServer(t *testing.T) {
	for _, host := range []string{"", "https:/", "https:", "http://", "https://:443",
		"https://hub.example?cluster=west", "https://hub.example/prefix#west"} {
		o, _, _ := sampleOptions()
		client := restfake.CreateHTTPClient(func(req *http.Request) (*http.Response, error) {
			t.Errorf("invalid server %q redirected to %s", host, req.URL)
			return nil, errors.New("unexpected request")
		})
		o.Kubernetes, o.ClusterInventory = nil, nil
		o.Config = &rest.Config{Host: host, Transport: client.Transport}
		if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
			t.Errorf("server %q produced %d reports, err=%v", host, len(reports), err)
		}
	}
}

func TestUnitRESTServerPreservesRoutingPrefix(t *testing.T) {
	api := observationServer(t, func(http.ResponseWriter, *http.Request) bool { return false })
	for _, tc := range []struct {
		prefix, wirePrefix string // An empty wire prefix means no requests are allowed.
	}{
		{"/clusters/west/", "/clusters/west"},
		{"/clusters/west%20zone", "/clusters/west%20zone"},
		{"/clusters/東京%20west", "/clusters/%E6%9D%B1%E4%BA%AC%20west"},
		{"/clusters/east%2Fwest", ""},
		{"/clusters/east%2fwest", ""},
		{"/clusters/東京%2F東", ""},
		{"/clusters/east zone%2fwest", ""},
		{"/clusters/東京/%41", ""},
		{"/", "/"},
		{"//", ""},
		{"/clusters//west", ""},
		{"/clusters/../west", ""},
		{"/clusters/%2e/west", ""},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			var hits atomic.Int32
			gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				hits.Add(1)
				if !strings.HasPrefix(req.URL.EscapedPath(), strings.TrimSuffix(tc.wirePrefix, "/")+"/") {
					t.Errorf("request lost gateway prefix: %s", req.URL.EscapedPath())
					http.NotFound(w, req)
					return
				}
				prefix := strings.ReplaceAll(strings.TrimSuffix(tc.prefix, "/"), "%20", " ")
				http.StripPrefix(prefix, api.Config.Handler).ServeHTTP(w, req)
			}))
			defer gateway.Close()
			o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			o.Kubernetes, o.ClusterInventory = nil, nil
			o.Config = &rest.Config{Host: gateway.URL + tc.prefix}
			rs, err := RunAll(t.Context(), o)
			if tc.wirePrefix != "" {
				if err != nil || len(rs) != 1 || hits.Load() == 0 {
					t.Fatalf("expected gateway requests, reports=%d, err=%v", len(rs), err)
				}
			} else if err == nil || len(rs) != 0 || hits.Load() != 0 {
				t.Fatalf("ambiguous prefix reached observation: hits=%d, reports=%d, err=%v", hits.Load(), len(rs), err)
			}
		})
	}
}

func TestUnitKubeconfigErrorIdentifiesOnlyTheFailedFile(t *testing.T) {
	dir := t.TempDir()
	valid, broken := filepath.Join(dir, "valid.yaml"), filepath.Join(dir, "broken.yaml")
	if err := os.WriteFile(valid, []byte("apiVersion: v1\nkind: Config\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(broken, []byte("users: ["), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBECONFIG", valid+string(os.PathListSeparator)+broken)
	_, err := loadKubeconfig(Options{Context: testOther})
	if err == nil || !strings.Contains(err.Error(), "broken.yaml") || strings.Contains(err.Error(), "valid.yaml") {
		t.Fatalf("expected the failing kubeconfig path: %v", err)
	}
}

func TestUnitRESTCredentialsRequireTLS(t *testing.T) {
	var hits atomic.Int32
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	})
	for _, host := range []string{server.URL, strings.TrimPrefix(server.URL, "http://")} {
		o, _, _ := sampleOptions()
		o.Kubernetes, o.ClusterInventory = nil, nil
		o.Config = &rest.Config{Host: host, BearerToken: "dummy"}
		if rs, err := RunAll(t.Context(), o); err == nil || len(rs) != 0 || hits.Load() != 0 {
			t.Errorf("expected setup error before a plaintext request, reports=%d, err=%v", len(rs), err)
		}
	}
}

func TestUnitRESTConfigChecksInlineTokenEvenWithTokenFile(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(observationHandler(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "token")
	const contents = "current\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, token string
		valid       bool
	}{
		{"leading newline", "\nother", false},
		{"rotated file", "previous\n", true},
		{"rotated file CRLF", "previous\r\n", true},
		{"empty line", "\n", false},
		{"empty CRLF", "\r\n", false},
		{"multiple trailing newlines", "other\n\n", false},
		{"trailing space", "other ", false},
		{"leading space", " current", false},
		{"trailing tab", "current\t", false},
		{"client-go file copy", contents, true},
		{"valid fallback", "other", true},
		{"file only", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits.Store(0)
			o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			o.ClusterInventory, o.Kubernetes = nil, nil
			o.Config = &rest.Config{
				Host: server.URL, Transport: server.Client().Transport, BearerToken: tc.token, BearerTokenFile: path,
			}
			rs, err := RunAll(t.Context(), o)
			if tc.valid {
				if err != nil || len(rs) != 1 || hits.Load() == 0 {
					t.Fatalf("expected an observation, got %d reports, %v", len(rs), err)
				}
			} else if err == nil || len(rs) != 0 || hits.Load() != 0 {
				t.Fatalf("invalid fallback allowed %d requests, %d reports, %v", hits.Load(), len(rs), err)
			}
			if o.Config.BearerToken != tc.token {
				t.Fatal("changed the caller's REST configuration")
			}
		})
	}
}

func TestUnitInvalidRESTCredentialsStopBeforeObservation(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(observationHandler(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "multiline")
	if err := os.WriteFile(path, []byte("one\ntwo\n"), 0600); err != nil {
		t.Fatal(err)
	}
	provider := &clientcmdapi.ExecConfig{
		Command:         filepath.Join(t.TempDir(), "missing"),
		APIVersion:      "client.authentication.k8s.io/v1",
		InteractiveMode: clientcmdapi.NeverExecInteractiveMode,
	}
	noMode := provider.DeepCopy()
	noMode.Command = os.Args[0]
	noMode.Args = []string{"-test.run=^$"}
	noMode.InteractiveMode = ""
	badEnv := noMode.DeepCopy()
	badEnv.InteractiveMode = clientcmdapi.NeverExecInteractiveMode
	badEnv.Env = []clientcmdapi.ExecEnvVar{{Value: "missing name"}}
	for _, tc := range []struct {
		name   string
		config rest.Config
	}{
		{"missing username", rest.Config{Password: "dummy"}},
		{"exec without interactive mode", rest.Config{ExecProvider: noMode}},
		{"exec without environment variable name", rest.Config{ExecProvider: badEnv}},
		{"exec with missing key", rest.Config{
			TLSClientConfig: rest.TLSClientConfig{CertData: []byte("dummy")}, ExecProvider: provider,
		}},
		{"exec with missing certificate", rest.Config{
			TLSClientConfig: rest.TLSClientConfig{KeyData: []byte("dummy")}, ExecProvider: provider,
		}},
		{"missing key", rest.Config{TLSClientConfig: rest.TLSClientConfig{CertData: []byte("dummy")}}},
		{"missing certificate", rest.Config{TLSClientConfig: rest.TLSClientConfig{KeyData: []byte("dummy")}}},
		{"bad token file", rest.Config{BearerTokenFile: path}},
		{"bad token file with fallback", rest.Config{BearerToken: "initial", BearerTokenFile: path}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, _ := sampleOptions()
			tc.config.Host = server.URL
			o.Config, o.ClusterInventory, o.Kubernetes = &tc.config, nil, nil
			hits.Store(0)
			rs, err := RunAll(t.Context(), o)
			if err == nil || len(rs) != 0 || hits.Load() != 0 {
				t.Fatalf("invalid client settings reached observation: %v, reports=%d", err, len(rs))
			}
			if tc.config.ExecProvider == noMode && !strings.Contains(err.Error(), "ExecProvider") {
				t.Fatalf("missing exec configuration location: %v", err)
			}
		})
	}
	t.Run("missing exec command", func(t *testing.T) {
		o, _, _ := sampleOptions()
		provider.InstallHint = "install the test plugin"
		o.Config = &rest.Config{Host: server.URL, ExecProvider: provider}
		o.ClusterInventory, o.Kubernetes = nil, nil
		if rs, err := RunAll(t.Context(), o); len(rs) != 0 || hits.Load() != 0 || err == nil ||
			!strings.Contains(err.Error(), provider.InstallHint) {
			t.Fatalf("expected the plugin installation hint before observation: %v", err)
		}
	})
	// With a static token client-go never invokes the plugin.
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	o.Config = &rest.Config{
		Host: server.URL, Transport: server.Client().Transport, BearerToken: "static", ExecProvider: provider,
	}
	o.ClusterInventory, o.Kubernetes = nil, nil
	if _, err := Run(t.Context(), o); err != nil || hits.Load() == 0 {
		t.Fatalf("unused plugin prevented static authentication: %v", err)
	}
}

func TestUnitInvalidClientCredentialsPreserveReports(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	config := `apiVersion: v1
kind: Config
current-context: local
contexts:
- name: local
  context: {cluster: hub, user: observer}
clusters:
- name: hub
  cluster: {server: "` + server.URL + `", insecure-skip-tls-verify: true}
users:
- name: observer
  user: {%s}
`
	for _, credentials := range []string{
		"exec: {apiVersion: client.authentication.k8s.io/v1, command: ./absent, interactiveMode: Never}",
		"client-certificate: client.crt, client-key: client.key",
		"client-key: missing.key",
		"client-key-data: a2V5",
		"client-certificate: client.crt",
		"client-certificate-data: Y2VydA==",
		"password: dummy",
		"token: '   '",
		"token: \"value\\n\"",
		"tokenFile: blank",
		"tokenFile: multiline",
		"token: fallback, tokenFile: multiline",
		"token: \"value\\n\", tokenFile: valid",
	} {
		for _, mode := range []string{"explicit-path", "context", "environment"} {
			t.Run(mode+"/"+credentials, func(t *testing.T) {
				dir := t.TempDir()
				hits.Store(0)
				for name, contents := range map[string]string{
					testKubeconfig: fmt.Sprintf(config, credentials),
					"client.crt":   "invalid",
					"client.key":   "invalid",
					"blank":        "\n",
					"valid":        "valid\n",
					"multiline":    "one\ntwo\n",
					"report.yaml":  "original",
				} {
					if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
						t.Fatal(err)
					}
				}
				path := filepath.Join(dir, testKubeconfig)
				args := []string{"-test.run=^TestConformance$", "--namespace=" + testInventory,
					"--report-dir=" + dir, "--report-format=yaml"}
				switch mode {
				case "explicit-path":
					args = append(args, "--kubeconfig="+path)
				case "context":
					args = append(args, "--context=local")
				}
				cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
				cmd.Env = append(os.Environ(), "KUBECONFIG="+path, "KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=")
				out, err := cmd.CombinedOutput()
				data, readErr := os.ReadFile(filepath.Join(dir, "report.yaml"))
				if err == nil || readErr != nil || string(data) != "original" || hits.Load() != 0 ||
					!bytes.Contains(out, []byte("no reports written")) {
					t.Fatalf("invalid client credentials started observation: %v, requests=%d, output=%s", err, hits.Load(), out)
				}
			})
		}
	}
}

func TestUnitExplicitConnectionCannotUseFallbackServer(t *testing.T) {
	var fallbackHits, targetHits atomic.Int32
	server := func(hits *atomic.Int32) *httptest.Server {
		return observationServer(t, func(http.ResponseWriter, *http.Request) bool {
			hits.Add(1)
			return false
		})
	}
	fallback, target := server(&fallbackHits), server(&targetHits)
	const current = "current-context: selected\n"
	config := `apiVersion: v1
kind: Config
contexts:
- name: selected
  context: {cluster: hub}
clusters:
- name: hub
  cluster: {server: "` + target.URL + `"}
`
	valid := current + config
	withUser := strings.Replace(valid, "cluster: hub}", "cluster: hub, user: observer}", 1)
	implicitServer := strings.Replace(withUser, target.URL, "", 1)
	badProxy := strings.Replace(valid, "{server:", "{proxy-url: 'ftp://user:dummy-password@proxy', server:", 1)
	for _, tc := range []struct {
		name, contents, context string
		useEnv, valid           bool
	}{
		{"empty file", "", "", false, false},
		{"no current context", config, "", false, false},
		{"missing context", valid, "missing", false, false},
		{"missing cluster", strings.Replace(valid, "cluster: hub", "cluster: absent", 1), "", false, false},
		{"missing user", withUser, "", false, false},
		{"HTTP with valid token", withUser +
			"users:\n- name: observer\n  user: {token: dummy}\n", "", false, false},
		{"HTTP with invalid token", withUser +
			"users:\n- name: observer\n  user: {token: \"one\\ntwo\"}\n", "", false, false},
		{"implicit missing user", withUser, "", true, false},
		{"implicit missing cluster", strings.Replace(valid, "cluster: hub", "cluster: absent", 1), "", true, false},
		{"HTTP default with token file", implicitServer +
			"users:\n- name: observer\n  user: {tokenFile: missing}\n", "", true, false},
		{"HTTP default with token", implicitServer +
			"users:\n- name: observer\n  user: {token: dummy}\n", "", true, false},
		{"empty server", strings.Replace(valid, target.URL, "", 1), "", false, false},
		{"missing host", strings.Replace(valid, target.URL, "https://:443", 1), "", false, false},
		{"double slash", strings.Replace(valid, target.URL, target.URL+"//", 1), "", false, false},
		{"escaped slash", strings.Replace(valid, target.URL, target.URL+"/a%2Fb", 1), "", false, false},
		{"mixed escapes", strings.Replace(valid, target.URL, target.URL+"/東京%2F東", 1), "", false, false},
		{"server query", strings.Replace(valid, target.URL, target.URL+"?cluster=west", 1), "", false, false},
		{"server fragment", strings.Replace(valid, target.URL, target.URL+"#west", 1), "", true, false},
		{"prefix and query", strings.Replace(valid, target.URL, target.URL+"/west?cluster=west", 1), "", false, false},
		{"invalid port", strings.Replace(valid, target.URL, "http://127.0.0.1:65536", 1), "", false, false},
		{"double port", strings.Replace(valid, target.URL, target.URL+":443", 1), "", false, false},
		{"invalid proxy", strings.Replace(valid, "{server:", "{proxy-url: 'http://:8080', server:", 1), "", false, false},
		{"unsupported proxy scheme", badProxy, "", false, false},
		{"default config proxy scheme", badProxy, "", true, false},
		{"duplicate clusters", badProxy + "- name: hub\n  cluster: {}\n", "", false, false},
		{"duplicate users",
			valid + "users:\n- name: u\n  user: {token: dummy-password}\n- name: u\n  user: {}\n", "", true, false},
		{"unnamed cluster without context", strings.Replace(strings.TrimPrefix(badProxy, current),
			"name: hub", "name: ''", 1), "", true, false},
		{"zero port", strings.Replace(valid, target.URL, "http://127.0.0.1:0", 1), "", false, false},
		{"context only without server", strings.Replace(config, target.URL, "", 1), "selected", true, false},
		{"bare host and port", strings.Replace(valid, "http://", "", 1), "", false, true},
		{"current context", valid, "", false, true},
		{"override context", config, "selected", false, true},
		{"context only", config, "selected", true, true},
		{"implicit connection", valid, "", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path, report := filepath.Join(dir, testKubeconfig), filepath.Join(dir, "report.yaml")
			if err := os.WriteFile(path, []byte(tc.contents), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(report, []byte("previous"), 0600); err != nil {
				t.Fatal(err)
			}
			args := []string{"-test.run=^TestConformance$", "--namespace=" + testInventory,
				"--cluster-manager=" + testManager, "--report-dir=" + dir, "--report-format=yaml", "--timeout=5s"}
			if !tc.useEnv {
				args = append(args, "--kubeconfig="+path)
			}
			if tc.context != "" {
				args = append(args, "--context="+tc.context)
			}
			// client-go reads KUBERNETES_MASTER during package initialization.
			cmd := exec.CommandContext(t.Context(), os.Args[0], args...)
			cmd.Env = append(os.Environ(), "HOME="+dir, "KUBECONFIG="+path, "KUBERNETES_MASTER="+fallback.URL,
				"KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=")
			out, err := cmd.CombinedOutput()
			if bytes.Contains(out, []byte("dummy-password")) {
				t.Fatal("kubeconfig credentials appeared in the test output")
			}
			if tc.name == "invalid port" && (!bytes.Contains(out, []byte("hub")) ||
				!bytes.Contains(out, []byte("selected")) || bytes.Contains(out, []byte("127.0.0.1:65536"))) {
				t.Fatalf("expected context and cluster instead of the server URL: %s", out)
			}
			got, readErr := os.ReadFile(report)
			hits, other := targetHits.Swap(0), fallbackHits.Swap(0)
			if readErr != nil || other != 0 || (err == nil) != tc.valid ||
				(!tc.valid && !bytes.Contains(out, []byte("no reports written"))) ||
				(hits > 0) != tc.valid || (string(got) != "previous") != tc.valid {
				t.Fatalf("target=%d fallback=%d exit=%v read=%v output=%s", hits, other, err, readErr, out)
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

func TestUnitExplicitEmptyListsDoNotSelectDefaults(t *testing.T) {
	for _, name := range []string{"apis", "profiles", "report-format"} {
		fs := flag.NewFlagSet("observer", flag.ContinueOnError)
		RegisterFlags(fs, &Options{})
		for _, value := range []string{"", " ", ",", " , , "} {
			if err := fs.Set(name, value); err == nil {
				t.Errorf("accepted --%s=%q", name, value)
			}
		}
	}
}

func TestUnitCLIRejectsUnparsedArguments(t *testing.T) {
	var hits atomic.Int32
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool {
		hits.Add(1)
		return false
	})
	dir := t.TempDir()
	path := filepath.Join(dir, "report.yaml")
	const previous = "previous run"
	if err := os.WriteFile(path, []byte(previous), 0600); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestConformance$",
			"--namespace="+testInventory, "--report-dir="+dir, "--report-format=yaml")
		cmd.Args = append(cmd.Args, args...)
		cmd.Env = append(os.Environ(), "HOME="+dir, "KUBECONFIG="+filepath.Join(dir, "missing"),
			"KUBERNETES_MASTER="+server.URL, "KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=")
		return cmd.CombinedOutput()
	}
	for _, args := range [][]string{
		{"--apis=ClusterProfile,", "PlacementDecision", "--report-output=per-api", "--kubeconfig=missing"},
		{"--mode", "--context=missing"},
		{"--scheduler-name", "-kubeconfig=missing"},
		{"--mode", "--help"},
		{"--contact", "-h"},
		{"--project", "--"},
		{"--mode", "--unknown=value"},
	} {
		out, err := run(args...)
		data, readErr := os.ReadFile(path)
		if err == nil || hits.Load() != 0 || readErr != nil || string(data) != previous ||
			!bytes.Contains(out, []byte("no reports written")) {
			t.Fatalf("%v: requests=%d, exit=%v, read=%v, output=%s", args, hits.Load(), err, readErr, out)
		}
	}
	if out, err := run("--mode=--context=local"); err != nil {
		t.Fatalf("explicit inline value: %v, output=%s", err, out)
	}
	report, err := ReadReport(path)
	if err != nil || report.Implementation.Mode != "--context=local" {
		t.Fatalf("lost inline mode: %v, %v", report.Implementation.Mode, err)
	}
}

func TestUnitPflagValueCanMatchGoFlagName(t *testing.T) {
	fs := flag.NewFlagSet("observer", flag.ContinueOnError)
	var o Options
	registerSharedFlags(fs, &o)
	flags := pflag.NewFlagSet("observer", pflag.ContinueOnError)
	flags.String("zone", "", "custom zone")
	flags.AddGoFlagSet(fs)
	args := []string{"--zone", "version", "--namespace", testInventory}
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	if err := validateTestArguments(fs, args); err != nil {
		t.Fatalf("pflag value mistaken for --version: %v", err)
	}
}

func TestUnitStandaloneFlagsRejectMissingValues(t *testing.T) {
	for _, parser := range []string{"flag", "pflag"} {
		t.Run(parser, func(t *testing.T) {
			fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			var called bool
			fs.Func("scheduler-name", "custom scheduler", func(string) error {
				called = true
				return nil
			})
			config := fs.String("kubeconfig", testKubeconfig, "config")
			var o Options
			RegisterFlags(fs, &o)
			before := o.Implementation.Mode
			parse := fs.Parse
			if parser == "pflag" {
				flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
				flags.AddGoFlagSet(fs)
				parse = flags.Parse
			}
			for _, args := range [][]string{
				{"--mode", "--context=missing"},
				{"--mode=--context=missing"},
				{"--project", "-kubeconfig=missing"},
				{"--contact", "--report-dir=elsewhere"},
				{"--scheduler-name", "--help"},
				{"--kubeconfig", "-h"},
				{"--mode", "--"},
				{"--mode", "--unknown=value"},
			} {
				if err := parse(args); err == nil {
					t.Errorf("accepted %v", args)
				}
			}
			if called || *config != testKubeconfig || o.Implementation.Mode != before ||
				o.Implementation.Project != "" || len(o.Implementation.Contact) != 0 {
				t.Fatal("an invalid value reached an option or its owner")
			}
			if err := parse([]string{"--mode", "-west", "--context=local", "--scheduler-name="}); err != nil {
				t.Fatal(err)
			}
			if !called || o.Implementation.Mode != "-west" || o.Context != "local" {
				t.Fatal("valid values did not reach their owners")
			}
		})
	}
}

func TestUnitExplicitFlagsCannotFallBackToDefaults(t *testing.T) {
	o := Options{Kubeconfig: "hub", Context: "inventory"}
	fs := flag.NewFlagSet("observer", flag.ContinueOnError)
	RegisterFlags(fs, &o)
	before := o
	for _, name := range []string{"kubeconfig", "context", "report-dir", "run-mode", "mode", "suite-version"} {
		for _, value := range []string{"", "   "} {
			if err := fs.Set(name, value); err == nil {
				t.Errorf("accepted --%s=%q", name, value)
			}
		}
	}
	for _, value := range []string{"0", "0s", "-1s", "no-duration"} {
		if err := fs.Set("timeout", value); err == nil {
			t.Errorf("accepted --timeout=%q", value)
		}
	}
	if o.Kubeconfig != before.Kubeconfig || o.Context != before.Context ||
		o.ReportDirectory != before.ReportDirectory || o.RunMode != before.RunMode ||
		o.Implementation.Mode != before.Implementation.Mode || o.Suite.Version != before.Suite.Version ||
		o.Timeout != before.Timeout {
		t.Fatal("invalid flags replaced defaults")
	}
	args := []string{
		"--kubeconfig=other.yaml", "--context=west", "--report-dir=out", "--run-mode=submission",
		"--mode=regional", "--suite-version=v1", "--timeout=2m",
	}
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	if o.Kubeconfig != "other.yaml" || o.Context != "west" || o.ReportDirectory != "out" ||
		o.RunMode != Submission || o.Implementation.Mode != "regional" ||
		o.Suite.Version != "v1" || o.Timeout != 2*time.Minute {
		t.Fatal("explicit flags did not replace defaults")
	}
}

func TestUnitPflagReadsValidatedOptions(t *testing.T) {
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	fs.String("kubeconfig", "", "controller config")
	var o Options
	RegisterFlags(fs, &o)
	flags := pflag.NewFlagSet("controller", pflag.ContinueOnError)
	flags.AddGoFlagSet(fs)
	if err := flags.Parse([]string{"--kubeconfig=" + testKubeconfig, "--context=west", "--timeout=2m"}); err != nil {
		t.Fatal(err)
	}
	if help := flags.FlagUsages(); strings.Contains(help, "csvFlag") {
		t.Errorf("pflag help exposes an internal type: %s", help)
	}
	for name, want := range map[string]string{"kubeconfig": testKubeconfig, "context": "west"} {
		if got, err := flags.GetString(name); err != nil || got != want {
			t.Errorf("reading --%s: got %q, err=%v", name, got, err)
		}
	}
	if got, err := flags.GetDuration("timeout"); err != nil || got != 2*time.Minute {
		t.Errorf("reading --timeout: got %s, err=%v", got, err)
	}
}

func TestUnitPreparsedKubeconfigCannotFallBackToDefaults(t *testing.T) {
	for _, callback := range []bool{false, true} {
		fs := flag.NewFlagSet("controller", flag.ContinueOnError)
		path := ""
		if callback {
			fs.Func("kubeconfig", "controller config", func(string) error { return nil })
			path = testKubeconfig
		} else {
			fs.String("kubeconfig", "default.yaml", "controller config")
		}
		if err := fs.Parse([]string{"--kubeconfig=" + path}); err != nil {
			t.Fatal(err)
		}
		o, k, _ := sampleOptions()
		o.Kubeconfig = "fallback.yaml"
		RegisterFlags(fs, &o)
		reports, err := RunAll(context.Background(), o)
		if err == nil || !strings.Contains(err.Error(), "kubeconfig") || len(reports) != 0 || len(k.Actions()) != 0 {
			t.Errorf("callback=%v: got %d reports, %d requests, err=%v", callback, len(reports), len(k.Actions()), err)
		}
	}
}

func TestUnitFreshFlagSetDoesNotInheritParseErrors(t *testing.T) {
	for _, name := range []string{kubeconfigFlag, schedulerNameFlag} {
		t.Run(name, func(t *testing.T) {
			previous := flag.NewFlagSet("previous", flag.ContinueOnError)
			previous.Func(name, "custom", func(string) error { return nil })
			if err := previous.Parse([]string{"--" + name + "=unreadable"}); err != nil {
				t.Fatal(err)
			}
			o, _, _ := decisionOptions(t, decisionSlice(0, "a"))
			RegisterFlags(previous, &o)
			if _, err := RunAll(t.Context(), o); err == nil {
				t.Fatal("late registration lost an explicit argument")
			}
			fresh := flag.NewFlagSet("fresh", flag.ContinueOnError)
			RegisterFlags(fresh, &o)
			if err := fresh.Parse([]string{"--scheduler-name="}); err != nil {
				t.Fatal(err)
			}
			if reports, err := RunAll(t.Context(), o); err != nil || len(reports) != 1 {
				t.Fatalf("fresh flag set returned %d reports, err=%v", len(reports), err)
			}
		})
	}
}

func TestUnitLateKubeconfigRegistrationCannotGuessFlagIntent(t *testing.T) {
	for _, owner := range []string{"", "owner.yaml"} {
		fs := flag.NewFlagSet("controller", flag.ContinueOnError)
		fs.String("kubeconfig", owner, "controller configuration")
		flags := pflag.NewFlagSet("controller", pflag.ContinueOnError)
		flags.AddGoFlagSet(fs)
		if err := flags.Parse([]string{"--kubeconfig=" + owner}); err != nil {
			t.Fatal(err)
		}
		o, k, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
		o.Kubeconfig = testKubeconfig
		RegisterFlags(fs, &o)
		if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 || len(k.Actions()) != 0 {
			t.Fatalf("ambiguous path %q produced %d reports, err=%v", owner, len(reports), err)
		}
	}
}

func TestUnitRegisterFlagsPreservesIndividuallyParsedPflags(t *testing.T) {
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
	for _, name := range []string{"kubeconfig", "scheduler-name", "decision-namespace"} {
		fs.String(name, "", "")
		flags.AddGoFlag(fs.Lookup(name))
	}
	args := []string{"--kubeconfig=west.yaml", "--scheduler-name=parsed", "--decision-namespace=west-ns"}
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	o := Options{Kubeconfig: "east.yaml", SchedulerName: "preset", DecisionNamespace: "east-ns"}
	RegisterFlags(fs, &o)
	if o.Kubeconfig != "west.yaml" || o.SchedulerName != "parsed" || o.DecisionNamespace != "west-ns" {
		t.Fatalf("lost parsed options: %s %s %s", o.Kubeconfig, o.SchedulerName, o.DecisionNamespace)
	}
}

func TestUnitPreparsedPflagCallbackCannotSelectDefaults(t *testing.T) {
	for _, name := range []string{"kubeconfig", "scheduler-name", "decision-namespace"} {
		fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
		fs.Func(name, "callback", func(string) error { return nil })
		flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
		flags.AddGoFlagSet(fs)
		if err := flags.Parse([]string{"--" + name + "=missing"}); err != nil {
			t.Fatal(err)
		}
		o, k, _ := decisionOptions(t, sampleDecision("d", testScheduler))
		RegisterFlags(fs, &o)
		if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 || len(k.Actions()) != 0 {
			t.Fatalf("lost --%s produced %d reports, err=%v", name, len(reports), err)
		}
	}
}

type kubeconfigPath string

func (p *kubeconfigPath) String() string { return string(*p) }
func (p *kubeconfigPath) Get() any       { return *p }
func (*kubeconfigPath) Type() string     { return "path" }
func (p *kubeconfigPath) Set(s string) error {
	*p = kubeconfigPath(filepath.Clean(s))
	return nil
}

func TestUnitRegisterFlagsPreservesKubeconfigOwnerType(t *testing.T) {
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	var path kubeconfigPath
	fs.Var(&path, "kubeconfig", "controller config")
	var o Options
	RegisterFlags(fs, &o)
	flags := pflag.NewFlagSet("controller", pflag.ContinueOnError)
	flags.AddGoFlagSet(fs)
	if err := flags.Parse([]string{"--kubeconfig=dir/../" + testKubeconfig}); err != nil {
		t.Fatal(err)
	}
	got := fs.Lookup("kubeconfig").Value.(flag.Getter).Get()
	kind := flags.Lookup("kubeconfig").Value.Type()
	if got != path || kind != "path" || o.Kubeconfig != testKubeconfig {
		t.Fatalf("owner=%T(%v), pflag type=%q, suite path=%q", got, got, kind, o.Kubeconfig)
	}
}

func TestUnitRegisterFlagsSharesExistingKubeconfig(t *testing.T) {
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	owner := fs.String("kubeconfig", "default.yaml", "controller configuration")
	var o Options
	RegisterFlags(fs, &o)
	if o.Kubeconfig != *owner || fs.Set("kubeconfig", " ") == nil || *owner != "default.yaml" {
		t.Fatal("lost controller default or accepted a blank path")
	}
	if err := fs.Parse([]string{"--kubeconfig=" + testKubeconfig}); err != nil {
		t.Fatal(err)
	}
	if *owner != testKubeconfig || o.Kubeconfig != *owner || fs.Lookup("kubeconfig").Value.(flag.Getter).Get() != *owner {
		t.Fatalf("controller=%q suite=%q", *owner, o.Kubeconfig)
	}
}

func TestUnitCommandLineUsesKubeconfigSelectedByTestMain(t *testing.T) {
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	path := fs.String("kubeconfig", "default.yaml", "controller config")
	o, k, _ := sampleOptions()
	registerSharedFlags(fs, &o)
	if err := fs.Parse(nil); err != nil {
		t.Fatal(err)
	}
	// TestMain can clear an unused default or set a path after parsing.
	*path = ""
	if got := commandLineOptions(fs, o); got.Kubeconfig != "" || got.kubeconfigFlag.invalid {
		t.Error("clearing an omitted default should allow standard loading")
	}
	*path = testKubeconfig
	if got := commandLineOptions(fs, o); got.Kubeconfig != testKubeconfig {
		t.Errorf("lost the owner's path: %q", got.Kubeconfig)
	}
	if err := fs.Set("kubeconfig", testKubeconfig); err != nil {
		t.Fatal(err)
	}
	*path = ""
	reports, err := RunAll(t.Context(), commandLineOptions(fs, o))
	if err == nil || len(reports) != 0 || len(k.Actions()) != 0 {
		t.Errorf("cleared explicit path produced %d reports, err=%v", len(reports), err)
	}
}

func TestUnitKubeconfigCallbackReceivesExplicitPath(t *testing.T) {
	var path string
	fs := flag.NewFlagSet("controller", flag.ContinueOnError)
	fs.Func("kubeconfig", "controller config", func(s string) error { path = s; return nil })
	o := Options{Kubeconfig: "inventory.yaml"}
	RegisterFlags(fs, &o)
	if err := fs.Parse([]string{"--kubeconfig=" + testKubeconfig}); err != nil {
		t.Fatal(err)
	}
	if path != testKubeconfig || o.Kubeconfig != path || fs.Lookup("kubeconfig").Value.String() != path {
		t.Fatalf("owner=%q suite=%q flag=%q", path, o.Kubeconfig, fs.Lookup("kubeconfig").Value.String())
	}
}

func TestUnitInjectedConnectionsIgnoreOnlyOmittedKubeconfigDefaults(t *testing.T) {
	server := observationServer(t, func(http.ResponseWriter, *http.Request) bool { return false })
	for _, useConfig := range []bool{false, true} {
		for _, usePflag := range []bool{false, true} {
			o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
			fs := flag.NewFlagSet("controller", flag.ContinueOnError)
			fs.String(kubeconfigFlag, testKubeconfig, "controller config")
			RegisterFlags(fs, &o)
			parse := fs.Parse
			if usePflag {
				flags := pflag.NewFlagSet("controller", pflag.ContinueOnError)
				flags.AddGoFlagSet(fs)
				parse = flags.Parse
			}
			if err := parse(nil); err != nil {
				t.Fatal(err)
			}
			if useConfig {
				o.Config = &rest.Config{Host: server.URL}
				o.Kubernetes, o.ClusterInventory = nil, nil
			}
			if _, err := RunAll(t.Context(), o); err != nil {
				t.Errorf("config=%t pflag=%t: omitted kubeconfig: %v", useConfig, usePflag, err)
			}
			if err := parse([]string{"--kubeconfig=" + testKubeconfig}); err != nil {
				t.Fatal(err)
			}
			if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
				t.Errorf("config=%t pflag=%t: ignored explicit kubeconfig", useConfig, usePflag)
			}
		}
	}
}

func TestUnitRegisterFlagsReplacesInheritedDefaults(t *testing.T) {
	register := func(o *Options, value string, args ...string) {
		t.Helper()
		fs := flag.NewFlagSet("downstream", flag.ContinueOnError)
		fs.String(kubeconfigFlag, value, "controller config")
		fs.String(schedulerNameFlag, value, "scheduler")
		fs.String(decisionNamespaceFlag, value, "namespace")
		RegisterFlags(fs, o)
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
	}
	for _, explicit := range []bool{false, true} {
		var o Options
		var args []string
		want := "second"
		if explicit {
			args = []string{"--kubeconfig=first", "--scheduler-name=first", "--decision-namespace=first"}
			want = "first"
		}
		register(&o, "first", args...)
		register(&o, "second")
		if o.Kubeconfig != want || o.SchedulerName != want || o.DecisionNamespace != want {
			t.Errorf("explicit=%t: path=%q scheduler=%q namespace=%q",
				explicit, o.Kubeconfig, o.SchedulerName, o.DecisionNamespace)
		}
	}
}

func TestUnitRebindingKeepsExplicitEmptySelectors(t *testing.T) {
	for _, shared := range []bool{false, true} {
		for _, usePflag := range []bool{false, true} {
			other := sampleDecision("b", testOther)
			other.Decisions[0].ClusterProfileRef.Name = "missing-profile"
			o, _, _ := decisionOptions(t, sampleDecision("a", testScheduler), other)
			register := func(owned bool, args ...string) {
				t.Helper()
				fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
				if owned {
					fs.String(schedulerNameFlag, testScheduler, "scheduler")
					fs.String(decisionNamespaceFlag, testDecisions, "namespace")
				}
				RegisterFlags(fs, &o)
				parse := fs.Parse
				if usePflag {
					flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
					flags.AddGoFlagSet(fs)
					parse = flags.Parse
				}
				if err := parse(args); err != nil {
					t.Fatal(err)
				}
			}
			register(shared, "--scheduler-name=")
			register(true)
			r, err := Run(t.Context(), o)
			if err == nil || r.Result != Failure || findResult(t, r, CheckReferenceResolution).Outcome != Failed {
				t.Errorf("shared=%t pflag=%t: missed invalid reference: %s, %v", shared, usePflag, r.Result, err)
			}
			register(shared, "--decision-namespace=")
			register(true)
			if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
				t.Errorf("shared=%t pflag=%t: ran with a cleared decision namespace", shared, usePflag)
			}
		}
	}
}

func TestUnitKubeconfigOptionTakesPrecedenceOverFlagDefault(t *testing.T) {
	for _, explicit := range []bool{false, true} {
		fs := flag.NewFlagSet("controller", flag.ContinueOnError)
		owner := fs.String("kubeconfig", "local.yaml", "controller config")
		o := Options{Kubeconfig: "inventory.yaml"}
		want := o.Kubeconfig
		if explicit {
			want = "local.yaml"
			if err := fs.Set("kubeconfig", want); err != nil {
				t.Fatal(err)
			}
		}
		RegisterFlags(fs, &o)
		v := fs.Lookup("kubeconfig").Value
		if v.String() != *owner || v.(flag.Getter).Get() != *owner {
			t.Errorf("owner has %q but lookup returns %q", *owner, v.String())
		}
		if o.Kubeconfig != want {
			t.Errorf("explicit=%t, got %q, want %q", explicit, o.Kubeconfig, want)
		}
		if err := fs.Parse([]string{"--kubeconfig=west.yaml"}); err != nil || o.Kubeconfig != "west.yaml" {
			t.Fatalf("explicit path ignored: %v, %v", o.Kubeconfig, err)
		}
	}
}

func TestUnitInventoryOnlyFilterIgnoresUnreadableScheduler(t *testing.T) {
	for _, standalone := range []bool{false, true} {
		o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
		o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
		o.ReportPerAPI, o.RunMode = true, Development
		fs := flag.NewFlagSet("observer", flag.ContinueOnError)
		fs.Func("scheduler-name", "selector", func(string) error { return nil })
		if err := fs.Set("scheduler-name", testScheduler); err != nil {
			t.Fatal(err)
		}
		if standalone {
			RegisterFlags(fs, &o)
			o.TestFilter = ClusterProfileAPI
		} else {
			registerLegacyFlags(fs)
			if err := fs.Set("ginkgo.label-filter", ClusterProfileAPI); err != nil {
				t.Fatal(err)
			}
			o = commandLineOptions(fs, o)
		}
		reports, err := RunAll(t.Context(), o)
		if err != nil || len(reports) != 1 || reports[0].Profiles[0].Name != ProducerProfile {
			t.Fatalf("standalone=%t reports=%d err=%v", standalone, len(reports), err)
		}
	}
}

func TestUnitUnregisteredSchedulerCallbackCannotSelectAll(t *testing.T) {
	for _, name := range []string{"scheduler-name", "decision-namespace"} {
		for _, parse := range []bool{false, true} {
			fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
			fs.Func(name, "selector", func(string) error { return nil })
			var err error
			if parse {
				err = fs.Parse([]string{"--" + name + "=" + testScheduler})
			} else {
				err = fs.Set(name, testScheduler)
			}
			if err != nil {
				t.Fatal(err)
			}
			registerPlacementDecisionFlags(fs)
			o, _, _ := decisionOptions(t, sampleDecision("d", testScheduler))
			o.SchedulerName = ""
			_, err = RunAll(t.Context(), commandLineOptions(fs, o))
			if err == nil || !strings.Contains(err.Error(), "cannot read --"+name) {
				t.Fatalf("expected registration error for %s (parsed=%t): %v", name, parse, err)
			}
		}
	}
}

func TestUnitUnregisteredPflagCallbackCannotSelectAll(t *testing.T) {
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	fs.Func("scheduler-name", "selector", func(string) error { return nil })
	flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
	flags.AddGoFlagSet(fs)
	if err := flags.Parse([]string{"--scheduler-name=" + testScheduler}); err != nil {
		t.Fatal(err)
	}
	o, _, _ := decisionOptions(t, sampleDecision("d", testScheduler))
	if _, err := RunAll(t.Context(), commandLineOptions(fs, o)); err == nil {
		t.Fatal("lost pflag selection widened the run to all schedulers")
	}
}

type hiddenStringFlag string

func (*hiddenStringFlag) String() string              { return "" }
func (hiddenStringFlag) MarshalText() ([]byte, error) { return nil, nil }
func (v *hiddenStringFlag) Get() any                  { return *v }
func (v *hiddenStringFlag) Set(s string) error {
	*v = hiddenStringFlag(s)
	return nil
}

type selectorValue string

func (v *selectorValue) String() string { return string(*v) }
func (v *selectorValue) Set(s string) error {
	*v = selectorValue(s)
	return nil
}

func (v selectorValue) MarshalText() ([]byte, error)     { return []byte(v), nil }
func (v *selectorValue) UnmarshalText(text []byte) error { return v.Set(string(text)) }

type trimmingScheduler string

func (v *trimmingScheduler) Get() any       { return string(*v) }
func (v *trimmingScheduler) String() string { return string(*v) }
func (v *trimmingScheduler) Set(s string) error {
	*v = trimmingScheduler(strings.TrimSpace(s))
	return nil
}

func TestUnitWhitespaceCannotClearSharedScheduler(t *testing.T) {
	for _, standalone := range []bool{true, false} {
		fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		owner := trimmingScheduler(testScheduler)
		fs.Var(&owner, schedulerNameFlag, "scheduler")
		if standalone {
			RegisterFlags(fs, &Options{})
		} else {
			registerPlacementDecisionFlags(fs)
		}
		if err := fs.Parse([]string{"--scheduler-name=  "}); err == nil || owner != testScheduler {
			t.Errorf("standalone=%t: whitespace reached scheduler owner, selection=%q, err=%v", standalone, owner, err)
		}
		if err := fs.Set(schedulerNameFlag, ""); err != nil || owner != "" {
			t.Errorf("standalone=%t: explicit empty selection failed: %v", standalone, err)
		}
	}
}

func TestUnitExplicitEmptySelectorClearsCustomDefault(t *testing.T) {
	type selector struct{ selectorValue }
	for _, kind := range []string{"value", "text", "struct"} {
		for _, standalone := range []bool{true, false} {
			fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
			value := selector{testScheduler}
			switch kind {
			case "text":
				fs.TextVar(&value.selectorValue, "scheduler-name", value.selectorValue, "scheduler")
			case "struct":
				fs.TextVar(&value, "scheduler-name", value, "scheduler")
			default:
				fs.Var(&value.selectorValue, "scheduler-name", "scheduler")
			}
			o, _, _ := decisionOptions(t, sampleDecision("a", testScheduler), sampleDecision("b", testOther))
			if standalone {
				RegisterFlags(fs, &o)
			} else {
				fs.String("decision-namespace", testDecisions, "namespace")
				registerPlacementDecisionFlags(fs)
			}
			if err := fs.Parse([]string{"--scheduler-name="}); err != nil {
				t.Errorf("standalone=%t: %v", standalone, err)
				continue
			}
			if !standalone {
				o = commandLineOptions(fs, o)
			}
			r, err := Run(t.Context(), o)
			if err != nil || value.selectorValue != "" || len(r.Environment.ObservedDecisions) != 2 {
				t.Errorf("%s standalone=%t: expected both schedulers, got %+v, %v", kind, standalone, r.Environment, err)
			}
		}
	}
}

type hiddenSelector string

func (*hiddenSelector) String() string { return "" }
func (v *hiddenSelector) Set(s string) error {
	*v = hiddenSelector(s)
	return nil
}

func TestUnitHiddenSelectorDoesNotImpersonateCallback(t *testing.T) {
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	var hidden hiddenSelector
	fs.Var(&hidden, "scheduler-name", "scheduler")
	o, _, _ := decisionOptions(t, sampleDecision("d", testScheduler))
	RegisterFlags(fs, &o)
	if err := fs.Set("scheduler-name", "all"); err == nil {
		t.Fatal("accepted a raw selector that the flag owner cannot expose")
	}
}

type unreadableSelector struct{ hiddenStringFlag }

func (*unreadableSelector) Get() any { return nil }

func TestUnitUnreadableSelectorCannotSelectAll(t *testing.T) {
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	fs.Var(&unreadableSelector{}, "scheduler-name", "scheduler")
	fs.String("decision-namespace", testDecisions, "namespace")
	registerPlacementDecisionFlags(fs)
	o, _, _ := decisionOptions(t, sampleDecision("d", testScheduler))
	if _, err := RunAll(t.Context(), commandLineOptions(fs, o)); err != nil {
		t.Fatalf("omitted selector should select all schedulers: %v", err)
	}
	if err := fs.Set("scheduler-name", "absent"); err != nil {
		t.Fatal(err)
	}
	if _, err := RunAll(t.Context(), commandLineOptions(fs, o)); err == nil {
		t.Fatal("an unreadable selector widened the run to all schedulers")
	}
}

func TestUnitSharedFlagsReadStringGetters(t *testing.T) {
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	var scheduler, path hiddenStringFlag
	fs.Var(&scheduler, "scheduler-name", "scheduler")
	fs.Var(&path, "kubeconfig", "controller configuration")
	if err := fs.Set("kubeconfig", testKubeconfig); err != nil {
		t.Fatal(err)
	}
	o := Options{APIs: []string{PlacementDecisionAPI}}
	RegisterFlags(fs, &o)
	registerPlacementDecisionFlags(fs)
	if err := fs.Parse([]string{"--scheduler-name=" + testScheduler}); err != nil {
		t.Fatal(err)
	}
	if err := fs.Set("decision-namespace", testDecisions); err != nil {
		t.Fatal(err)
	}
	input, _, _ := decisionOptions(t, decisionSlice(0, "a"), sampleDecision("other", testOther))
	input.Kubeconfig, input.SchedulerName = o.Kubeconfig, ""
	got := commandLineOptions(fs, input)
	if o.SchedulerName != testScheduler || got.Kubeconfig != testKubeconfig || got.SchedulerName != testScheduler {
		t.Fatalf("kubeconfig=%q standalone=%q global=%q", got.Kubeconfig, o.SchedulerName, got.SchedulerName)
	}
	got.Kubeconfig = "" // Exercise the parsed scheduler with the injected clients.
	r, err := Run(t.Context(), got)
	if err != nil || len(r.Environment.ObservedDecisions) != 1 || r.Environment.ObservedDecisions[0].Name != "app-0" {
		t.Fatalf("unexpected scheduler selection: %+v, err=%v", r.Environment, err)
	}
}

func TestUnitPlacementDecisionCallbacksPreserveSelection(t *testing.T) {
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	var scheduler, namespace string
	fs.Func("scheduler-name", "scheduler", func(s string) error { scheduler = s; return nil })
	fs.Func("decision-namespace", "namespace", func(s string) error { namespace = s; return nil })
	registerPlacementDecisionFlags(fs)
	registerPlacementDecisionFlags(fs)
	args := []string{"--scheduler-name=" + testScheduler, "--decision-namespace=" + testDecisions}
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	other := sampleDecision("excluded", testOther)
	other.Decisions[0].ClusterProfileRef.Name = "missing"
	o, _, _ := decisionOptions(t, sampleDecision("selected", testScheduler), other)
	o.SchedulerName, o.DecisionNamespace = "", ""
	r, err := Run(context.Background(), commandLineOptions(fs, o))
	if err != nil || scheduler != testScheduler || namespace != testDecisions ||
		len(r.Environment.ObservedDecisions) != 1 {
		t.Fatalf("lost scheduler callback selection: %q, %q, %v", scheduler, namespace, err)
	}
	if err := fs.Set("scheduler-name", ""); err != nil {
		t.Fatal(err)
	}
	r, _ = Run(t.Context(), commandLineOptions(fs, o))
	if scheduler != "" || len(r.Environment.ObservedDecisions) != 2 {
		t.Fatal("an explicit empty scheduler name should select both revisions")
	}
}

func TestUnitRegisterFlagsBindsSchedulerSelection(t *testing.T) {
	const preset = "preset"
	for _, owner := range []string{"suite", "caller string", "callback", preset} {
		t.Run(owner, func(t *testing.T) {
			fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
			var scheduler string
			switch owner {
			case "caller string":
				fs.StringVar(&scheduler, "scheduler-name", "", "scheduler under test")
			case "callback", preset:
				fs.Func("scheduler-name", "", func(s string) error { scheduler = s; return nil })
			}
			if owner == preset {
				if err := fs.Set("scheduler-name", testScheduler); err != nil {
					t.Fatal(err)
				}
			}
			o, _, _ := decisionOptions(t, sampleDecision("a", testScheduler), sampleDecision("b", testOther))
			o.SchedulerName, o.DecisionNamespace = "", ""
			RegisterFlags(fs, &o)
			if owner == preset {
				o.DecisionNamespace = testDecisions
				if reports, err := RunAll(t.Context(), o); err == nil || len(reports) != 0 {
					t.Fatal("unreadable preset allowed a run")
				}
			}
			if err := fs.Parse([]string{"--scheduler-name", testScheduler, "--decision-namespace", testDecisions}); err != nil {
				t.Fatal(err)
			}
			r, err := Run(t.Context(), o)
			if err != nil || len(r.Environment.ObservedDecisions) != 1 || owner != "suite" && scheduler != testScheduler {
				t.Fatalf("owner=%q selection=%q err=%v", scheduler, o.SchedulerName, err)
			}
		})
	}
}

func TestUnitFlagHelp(t *testing.T) {
	fs := flag.NewFlagSet("observer", flag.ContinueOnError)
	var output bytes.Buffer
	fs.SetOutput(&output)
	RegisterFlags(fs, &Options{})
	if err := fs.Parse([]string{"-help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help error: %v", err)
	}
	if output.Len() == 0 || strings.Contains(output.String(), "panic calling String") {
		t.Fatalf("invalid help output: %s", output.String())
	}
}

func TestUnitLegacyFilters(t *testing.T) {
	const legacyRequired = "--ginkgo.label-filter=Required"
	for _, owner := range []string{"observer", "ginkgo"} {
		for _, tc := range []struct {
			name      string
			args      []string
			mode      string
			selection string
			result    Result
			wantErr   string
		}{
			{name: "unfiltered"},
			{name: "legacy", args: []string{legacyRequired}, selection: RequiredLabel},
			{name: "current", args: []string{"--test-filter=Required"}, selection: RequiredLabel},
			{
				name:      "combined",
				args:      []string{legacyRequired, "--test-filter=Optional || " + CheckManagerValue},
				selection: CheckManagerValue, result: Partial,
			},
			{
				name:      "reverse order",
				args:      []string{"--test-filter=Optional || " + CheckManagerValue, legacyRequired},
				selection: CheckManagerValue, result: Partial,
			},
			{name: "no match", args: []string{"--ginkgo.label-filter=NoSuchLabel"}, wantErr: "no checks selected"},
			{
				name:    "disjoint",
				args:    []string{legacyRequired, "--test-filter=Optional"},
				wantErr: "no checks selected",
			},
			{
				name: "submission", args: []string{legacyRequired}, mode: Submission,
				wantErr: "submission runs cannot filter checks",
			},
		} {
			t.Run(owner+"/"+tc.name, func(t *testing.T) {
				fs := flag.NewFlagSet("observer", flag.ContinueOnError)
				if owner == "ginkgo" {
					fs.String("ginkgo.label-filter", "", "Ginkgo-owned filter")
					fs.Bool("ginkgo.v", false, "Ginkgo-owned verbosity")
				}
				o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
				o.RunMode = Development
				o.SupportedFeatures = nil
				if tc.mode != "" {
					o.RunMode = tc.mode
				}
				RegisterFlags(fs, &o)
				registerLegacyFlags(fs)
				if err := fs.Parse(tc.args); err != nil {
					t.Fatal(err)
				}
				originalFilter := o.TestFilter
				r, err := Run(context.Background(), commandLineOptions(fs, o))
				if o.TestFilter != originalFilter {
					t.Fatal("filter changed in caller-owned options")
				}
				if tc.wantErr != "" {
					if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
						t.Fatalf("expected %q, got %v", tc.wantErr, err)
					}
					return
				}
				wantResult := tc.result
				if wantResult == "" {
					wantResult = Success
				}
				if r.Result != wantResult || (err == nil) != (wantResult == Success) {
					t.Fatalf("result=%s err=%v", r.Result, err)
				}
				for _, check := range r.Profiles[0].Tests {
					want := Skipped
					if tc.selection == "" || check.ID == tc.selection ||
						(tc.selection == RequiredLabel && check.Feature == "") {
						want = Passed
					}
					if check.Outcome != want {
						t.Fatalf("unexpected selection: %+v", check)
					}
				}
			})
		}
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
