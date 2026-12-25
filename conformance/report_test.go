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
	"html/template"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	cp "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
)

func completeReport(t *testing.T) ConformanceReport {
	t.Helper()
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	r, err := Run(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestUnitSubmissionAcceptance(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*ConformanceReport)
	}{
		{"unknown schema", func(r *ConformanceReport) { r.APIVersion = "other/v1" }},
		{"empty metadata", func(r *ConformanceReport) { r.Implementation.Project = "" }},
		{"missing contact", func(r *ConformanceReport) { r.Implementation.Contact = nil }},
		{"dirty suite", func(r *ConformanceReport) { r.Suite.Dirty = true }},
		{"dirty implementation", func(r *ConformanceReport) { r.Implementation.Dirty = true }},
		{"invalid source revision", func(r *ConformanceReport) { r.Suite.Revision = "main" }},
		{"moving spec", func(r *ConformanceReport) { r.Specification.Revision = "master" }},
		{"wrong catalog", func(r *ConformanceReport) { r.Suite.CatalogDigest = "wrong" }},
		{"missing check", func(r *ConformanceReport) { r.Profiles[0].Tests = r.Profiles[0].Tests[1:] }},
		{"duplicate check", func(r *ConformanceReport) { r.Profiles[0].Tests[1] = r.Profiles[0].Tests[0] }},
		{"tampered count", func(r *ConformanceReport) { r.Profiles[0].Statistics.Passed++ }},
		{"tampered result", func(r *ConformanceReport) {
			r.Profiles[0].Tests[0].Outcome = Skipped
			r.Profiles[0].Tests[0].Message = "filtered"
		}},
		{"empty outcome reason", func(r *ConformanceReport) { r.Profiles[0].Tests[0].Outcome = Skipped; finish(r) }},
		{"development result", func(r *ConformanceReport) { r.RunMode = Development }},
		{"no observed profiles", func(r *ConformanceReport) { r.Environment.ObservedProfiles = nil }},
		{"missing expected members", func(r *ConformanceReport) { r.Environment.ExpectedClusters = 100 }},
		{"invalid observed name", func(r *ConformanceReport) { r.Environment.ObservedProfiles[0].Name = "a/b" }},
		{"blank UID", func(r *ConformanceReport) { r.Environment.ObservedProfiles[0].UID = " " }},
		{"blank resource version", func(r *ConformanceReport) { r.Environment.ObservedProfiles[0].ResourceVersion = " " }},
		{"blank Kubernetes version", func(r *ConformanceReport) { r.Environment.KubernetesVersion = " " }},
		{"unexpanded variable", func(r *ConformanceReport) { r.Implementation.URL = "https://$ORG/project" }},
		{"placeholder host", func(r *ConformanceReport) { r.Implementation.URL = "https://<org>/project" }},
		{"ambiguous port", func(r *ConformanceReport) { r.Implementation.URL = "http://host:8000:9000" }},
		{"unknown environment", func(r *ConformanceReport) { r.Environment.KubernetesVersion = "" }},
		{"failure", func(r *ConformanceReport) {
			r.Profiles[0].Tests[0].Outcome = Failed
			r.Profiles[0].Tests[0].Message = "not served"
			finish(r)
		}},
		{"unknown", func(r *ConformanceReport) {
			r.Profiles[0].Tests[0].Outcome = Unknown
			r.Profiles[0].Tests[0].Message = "access denied"
			finish(r)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := completeReport(t)
			tc.modify(&r)
			if err := ValidateReport(r, true); err == nil {
				t.Fatal("invalid submission accepted")
			}
		})
	}
	r := completeReport(t)
	r.Profiles[0].Tests[0].Outcome = Skipped
	r.Profiles[0].Tests[0].Message = "unverified"
	finish(&r)
	if r.Result != Partial {
		t.Fatal(r.Result)
	}
	if err := ValidateReport(r, true); err != nil {
		t.Fatal(err)
	}
}

func TestUnitSubmissionRejectsFilteredChecks(t *testing.T) {
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	o.RunMode, o.TestFilter, o.SupportedFeatures = Development, RequiredLabel, nil
	r, err := Run(t.Context(), o)
	if err != nil || r.Result != Success || r.Profiles[0].Statistics.Skipped == 0 {
		t.Fatalf("expected filtered development success, got %s: %v", r.Result, err)
	}
	r.RunMode = Submission
	if err := ValidateReport(r, true); err == nil {
		t.Error("accepted a filtered development run as a submission")
	}
	dir := t.TempDir()
	if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
		t.Fatal(err)
	}
	var matrix bytes.Buffer
	if err := GenerateMatrix(dir, &matrix); err == nil || matrix.Len() != 0 {
		t.Fatal("matrix accepted filtered checks")
	}
}

func TestUnitSelectLegacyClusterManager(t *testing.T) {
	for _, manager := range []string{"-legacy-manager", "legacy/manager"} {
		t.Run(manager, func(t *testing.T) {
			// Profiles created through v1alpha1 may have a manager name that
			// cannot be represented in the optional manager label.
			legacy := sampleProfile("legacy", testInventory, "legacy-id")
			legacy.Spec.ClusterManager.Name = manager
			delete(legacy.Labels, cp.LabelClusterManagerKey)
			o, _, _ := sampleOptions(legacy, sampleProfile("other", testInventory, "other-id"))
			o.ClusterManager = manager
			o.ExpectedClusters = 1
			o.SupportedFeatures = nil
			reports, err := RunAll(t.Context(), o)
			if err != nil || len(reports) != 1 || reports[0].Result != Success {
				t.Fatalf("legacy manager selection returned %d reports, err=%v", len(reports), err)
			}
			r := reports[0]
			if r.Environment.ClusterManager != manager {
				t.Fatalf("report lost the manager filter %q", manager)
			}
			if err := ValidateReport(r, true); err != nil {
				t.Fatalf("legacy manager submission: %v", err)
			}
			dir := t.TempDir()
			if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
				t.Fatal(err)
			}
			var matrix bytes.Buffer
			if err := GenerateMatrix(dir, &matrix); err != nil {
				t.Fatalf("legacy manager matrix: %v", err)
			}
		})
	}
}

func TestUnitLegacyManagerCannotClaimAMatchingLabel(t *testing.T) {
	legacy := sampleProfile("legacy", testInventory, "legacy-id")
	legacy.Spec.ClusterManager.Name = "legacy/manager"
	delete(legacy.Labels, cp.LabelClusterManagerKey)
	for _, manager := range []string{"", legacy.Spec.ClusterManager.Name, testManager} {
		o, _, _ := sampleOptions(legacy, sampleProfile("other", testInventory, "other-id"))
		o.ClusterManager = manager
		o.SupportedFeatures = nil
		r, err := Run(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		p := &r.Profiles[0]
		p.SupportedFeatures = []string{ClusterManagerLabel}
		for i, check := range p.Tests {
			if check.ID == CheckManagerPresence {
				p.Tests[i].Outcome = Passed
				p.Tests[i].Message = ""
			}
		}
		finish(&r)
		if manager == testManager {
			if err := ValidateReport(r, true); err != nil {
				t.Fatal(err)
			}
		} else {
			rejectSubmission(t, r)
		}
	}
}

func TestUnitSubmissionCountsOnlyManagedProfiles(t *testing.T) {
	other := sampleProfile("b", testInventory, "id-b")
	other.Spec.ClusterManager.Name = testOther
	other.Labels[cp.LabelClusterManagerKey] = testOther
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"), other)
	o.ExpectedClusters = 1
	r, err := Run(t.Context(), o)
	if err != nil || len(r.Environment.ObservedProfiles) != 2 {
		t.Fatalf("profiles outside the selected manager should be allowed: %v", err)
	}
	r.Environment.ExpectedClusters = 2
	rejectSubmission(t, r)
	r.Environment.ExpectedClusters = 0
	r.Environment.ClusterManager = "missing"
	rejectSubmission(t, r)
	r.Environment.ClusterManager = ""
	r.Environment.ExpectedClusters = 1
	rejectSubmission(t, r)
	r.Environment.ExpectedClusters = 2
	if err := ValidateReport(r, true); err != nil {
		t.Fatal(err)
	}
	r.Environment.ObservedProfiles[1].ClusterManager = nil
	rejectSubmission(t, r)
}

func TestUnitSubmissionRejectsInvalidSliceLabels(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{cp.DecisionKeyLabel, " "},
		{cp.PlacementKeyLabel, "app/one"},
		{decisionRevisionLabel, strings.Repeat("r", 64)},
		{cp.DecisionIndexLabel, strings.Repeat("0", 63)},
		{"unrelated", "label"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			o, _, _ := decisionOptions(t, decisionSlice(0, "a"), decisionSlice(1, "b"))
			r, err := Run(t.Context(), o)
			if err != nil {
				t.Fatal(err)
			}
			for _, d := range r.Environment.ObservedDecisions {
				value := tc.value
				if tc.key == cp.DecisionIndexLabel {
					value += *d.Labels[tc.key]
				}
				d.Labels[tc.key] = &value
			}
			rejectSubmission(t, r)
		})
	}
}

func TestUnitSubmissionRequiresExplicitSliceLabels(t *testing.T) {
	o, _, _ := decisionOptions(t, sampleDecision("plain", testScheduler))
	r, err := Run(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	d := &r.Environment.ObservedDecisions[0]
	d.Labels[decisionRevisionLabel] = nil
	rejectSubmission(t, r)
	d.Labels = nil
	rejectSubmission(t, r)
}

func TestUnitYAMLPreservesSchedulerSelection(t *testing.T) {
	a, b := decisionSlice(0, "a"), decisionSlice(1, "missing")
	b.SchedulerName = "\n" + testScheduler
	b.Labels[decisionRevisionLabel] = "earlier"
	o, _, _ := decisionOptions(t, a, b)
	o.Implementation.Mode = "\tregional\ntest"
	r, err := Run(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
		t.Fatal(err)
	}
	loaded, err := ReadReport(filepath.Join(dir, "report.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Implementation.Mode != o.Implementation.Mode {
		t.Errorf("lost implementation mode: %q", loaded.Implementation.Mode)
	}
	if got := loaded.Environment.RelatedDecisions; len(got) != 1 ||
		got[0].SchedulerName == nil || *got[0].SchedulerName != b.SchedulerName {
		t.Errorf("lost scheduler name: %+v", got)
	}
	if err := ValidateReport(loaded, true); err != nil {
		t.Fatal(err)
	}
}

func TestUnitSubmissionRequiresSchedulerMatch(t *testing.T) {
	unnamed, sibling := decisionSlice(0, "a"), decisionSlice(1, "b")
	unnamed.SchedulerName, sibling.SchedulerName = "", ""
	other := decisionSlice(1, "b")
	other.SchedulerName = testOther
	other.Labels[decisionRevisionLabel] = "next"
	for _, tc := range []struct {
		name      string
		decisions []runtime.Object
	}{
		{"single unnamed", []runtime.Object{sampleDecision("plain", "")}},
		{"unnamed slices", []runtime.Object{unnamed, sibling}},
		{"different scheduler", []runtime.Object{sampleDecision("a", testOther), sampleDecision("b", testOther)}},
		{"unrelated unnamed decision", []runtime.Object{decisionSlice(0, "a"), sampleDecision("plain", "")}},
		{"different revisions", []runtime.Object{decisionSlice(0, "a"), other}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o, _, _ := decisionOptions(t, tc.decisions...)
			o.SchedulerName = ""
			r, err := Run(t.Context(), o)
			if err != nil {
				t.Fatal(err)
			}
			r.Environment.SchedulerName = testScheduler
			rejectSubmission(t, r)
		})
	}
}

func TestUnitSubmissionCannotPromoteSliceResults(t *testing.T) {
	for _, tc := range []struct {
		name, index, check string
		original, changed  Outcome
	}{
		{"gap", "2", CheckDecisionKeyCorrelation, Skipped, Passed},
		{"duplicate", "0", CheckDecisionIndexOrdering, Failed, Skipped},
		{"missing", "", CheckDecisionIndexOrdering, Failed, Skipped},
		{"invalid", "invalid", CheckDecisionIndexOrdering, Failed, Skipped},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := decisionSlice(2, "b")
			if tc.index == "" {
				delete(next.Labels, cp.DecisionIndexLabel)
			} else {
				next.Labels[cp.DecisionIndexLabel] = tc.index
			}
			o, _, _ := decisionOptions(t, decisionSlice(0, "a"), next)
			o.RunMode = Development
			if tc.check == CheckDecisionIndexOrdering {
				o.SupportedFeatures = []string{OrderedDecisionSlices}
			}
			r, _ := Run(t.Context(), o)
			if original := findResult(t, r, tc.check); original.Outcome != tc.original {
				t.Fatalf("unexpected observation: %+v", original)
			}
			r.RunMode = Submission
			for i, check := range r.Profiles[0].Tests {
				if check.ID == tc.check {
					r.Profiles[0].Tests[i].Outcome = tc.changed
					r.Profiles[0].Tests[i].Message = "another revision"
				}
			}
			finish(&r)
			if r.Result != Success && r.Result != Partial {
				t.Fatal(r.Result)
			}
			rejectSubmission(t, r)
		})
	}
}

func rejectSubmission(t *testing.T, r ConformanceReport) {
	t.Helper()
	if err := ValidateReport(r, true); err == nil {
		t.Error("validator accepted inconsistent observations")
	}
	dir := t.TempDir()
	if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
		t.Fatal(err)
	}
	var matrix bytes.Buffer
	if err := GenerateMatrix(dir, &matrix); err == nil || matrix.Len() != 0 {
		t.Error("matrix accepted inconsistent observations")
	}
}

func TestUnitSubmissionRequiresEvidenceForAnIndexFromAnotherRevision(t *testing.T) {
	middle := decisionSlice(1, "not-selected")
	middle.SchedulerName = ""
	middle.Labels[decisionRevisionLabel] = "another"
	o, _, _ := decisionOptions(t, decisionSlice(0, "a"), decisionSlice(2, "b"), middle, sampleDecision("other", testOther))
	r, err := Run(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	related := r.Environment.RelatedDecisions
	if len(related) != 1 || related[0].Name != middle.Name {
		t.Fatalf("expected only the slice explaining index 1, got %+v", related)
	}
	r.Environment.RelatedDecisions = nil
	rejectSubmission(t, r)
	r.Environment.RelatedDecisions = related
	*related[0].Labels[decisionRevisionLabel] = "not/valid"
	rejectSubmission(t, r)
	*related[0].Labels[decisionRevisionLabel] = "another"
	*related[0].SchedulerName = testOther
	rejectSubmission(t, r)
	*related[0].SchedulerName = testScheduler
	rejectSubmission(t, r)
}

func TestUnitSubmissionRequiresRecordedSchedulerNames(t *testing.T) {
	for _, revision := range []string{"", "earlier"} {
		first, middle, last := decisionSlice(0, "a"), decisionSlice(1), decisionSlice(2, "b")
		middle.SchedulerName = ""
		middle.Labels[decisionRevisionLabel] = revision
		o, _, _ := decisionOptions(t, first, middle, last)
		r, err := Run(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, "report.yaml")
		original, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, replacement := range []string{"", "schedulerName: null"} {
			modified := bytes.Replace(original, []byte(`schedulerName: ""`), []byte(replacement), 1)
			if bytes.Equal(modified, original) {
				t.Fatal("expected a recorded empty scheduler name")
			}
			if err := os.WriteFile(path, modified, 0600); err != nil {
				t.Fatal(err)
			}
			report, err := ReadReport(path)
			if err == nil && ValidateReport(report, true) == nil {
				t.Errorf("accepted %q for revision %q", replacement, revision)
			}
			var matrix bytes.Buffer
			if err := GenerateMatrix(dir, &matrix); err == nil || matrix.Len() != 0 {
				t.Errorf("matrix accepted %q for revision %q", replacement, revision)
			}
		}
	}
}

func TestUnitSubmissionIncludesSchedulerSiblings(t *testing.T) {
	for _, name := range []string{"", testOther} {
		a, b := decisionSlice(0, "a"), decisionSlice(1, "b")
		b.SchedulerName = name
		a.Labels["unrelated"] = "private"
		o, _, _ := decisionOptions(t, a, b)
		r, err := Run(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
			t.Fatal(err)
		}
		r, err = ReadReport(filepath.Join(dir, "report.yaml"))
		if err != nil {
			t.Fatal(err)
		}
		if err := ValidateReport(r, true); err != nil {
			t.Fatal(err)
		}
		observed := r.Environment.ObservedDecisions
		if len(observed) != 2 || observed[0].Labels["unrelated"] != nil ||
			observed[1].SchedulerName == nil || *observed[1].SchedulerName != name {
			t.Fatalf("unexpected slice metadata: %+v", observed)
		}
		*observed[1].SchedulerName = testScheduler
		if name == "" && ValidateReport(r, true) == nil {
			t.Error("accepted inconsistent SchedulerNamePresence outcome")
		}
	}
}

func TestUnitSubmissionRequiresEvidenceForSliceChecks(t *testing.T) {
	o, _, _ := decisionOptions(t, decisionSlice(0, "a"), decisionSlice(1, "b"), sampleDecision("plain", testScheduler))
	o.SupportedFeatures = []string{OrderedDecisionSlices, DeterministicSliceNames}
	r, err := Run(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	observed := r.Environment.ObservedDecisions
	observed[1].Name = "app-01"
	if err := ValidateReport(r, true); err != nil {
		t.Fatalf("rejected zero-padded index or independent plain name: %v", err)
	}
	revision := "next"
	observed[1].Labels[decisionRevisionLabel] = &revision
	if err := ValidateReport(r, true); err == nil {
		t.Error("accepted passing ordering across revisions")
	}
	delete(observed[1].Labels, decisionRevisionLabel)
	observed[1].Name = "other-1"
	if err := ValidateReport(r, true); err == nil {
		t.Error("accepted passing slice names and ordering without a shared base")
	}
	r.Environment.ObservedDecisions = observed[:1]
	if err := ValidateReport(r, true); err == nil {
		t.Error("accepted passing ordering with only one slice")
	}
	o, _, _ = decisionOptions(t, decisionSlice(0, "a"))
	r, err = Run(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	r.Environment.ObservedDecisions[0].Name = "plain"
	if err := ValidateReport(r, true); err == nil {
		t.Error("accepted passing slice names with no numeric suffix")
	}
}

func TestUnitSubmissionRejectsMixedEnvironmentsAndDuplicateUIDs(t *testing.T) {
	o, _, _ := decisionOptions(t, decisionSlice(0, "a"), decisionSlice(1, "b"))
	decisions, err := Run(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	profiles := completeReport(t)
	for _, tc := range []struct {
		name   string
		report ConformanceReport
		change func(*Environment)
	}{
		{"decision namespace on inventory", profiles, func(e *Environment) { e.DecisionNamespace = testDecisions }},
		{"blank scheduler", decisions, func(e *Environment) { e.SchedulerName = "  " }},
		{"blank manager", profiles, func(e *Environment) { e.ClusterManager = "  " }},
		{"scheduler on inventory", profiles, func(e *Environment) { e.SchedulerName = testScheduler }},
		{"decisions on inventory", profiles, func(e *Environment) {
			e.ObservedDecisions = decisions.Environment.ObservedDecisions
		}},
		{"inventory on decisions", decisions, func(e *Environment) { e.InventoryNamespace = testInventory }},
		{"manager on decisions", decisions, func(e *Environment) { e.ClusterManager = testManager }},
		{"count on decisions", decisions, func(e *Environment) { e.ExpectedClusters = -1 }},
		{"profiles on decisions", decisions, func(e *Environment) {
			e.ObservedProfiles = profiles.Environment.ObservedProfiles
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.report
			tc.change(&r.Environment)
			if err := ValidateReport(r, true); err == nil {
				t.Fatal("accepted inconsistent environment")
			}
		})
	}
	observed := decisions.Environment.ObservedDecisions
	observed[1].UID = observed[0].UID
	err = ValidateReport(decisions, true)
	if err == nil || !strings.Contains(err.Error(), observed[0].UID) ||
		!strings.Contains(err.Error(), observed[0].Name) || !strings.Contains(err.Error(), observed[1].Name) {
		t.Fatalf("duplicate UID should identify both objects: %v", err)
	}
}

func TestUnitReportPathConflictsPreserveEarlierFiles(t *testing.T) {
	o, _, _ := decisionOptions(t, sampleDecision("d", testScheduler))
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.ReportPerAPI = true
	reports, err := RunAll(t.Context(), o)
	if err != nil {
		t.Fatal(err)
	}
	for _, multi := range []bool{false, true} {
		dir := t.TempDir()
		first, last := "report.html", "report.yaml"
		if multi {
			first, last = "report-clusterprofile.html", "report-placementdecision.yaml"
		}
		path := filepath.Join(dir, first)
		if err := os.WriteFile(path, []byte("previous"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, last), 0700); err != nil {
			t.Fatal(err)
		}
		formats := []string{ReportFormatHTML, ReportFormatYAML}
		// Before MkdirAll, a missing path component hides the conflict.
		dir = filepath.Join(dir, "new") + string(os.PathSeparator) + ".."
		if multi {
			err = writeReports(dir, formats, true, reports)
		} else {
			err = WriteReports(dir, formats, false, reports[0])
		}
		if err == nil || !strings.Contains(err.Error(), last) {
			t.Fatalf("expected conflict at %s, got %v", last, err)
		}
		if got, err := os.ReadFile(path); err != nil || string(got) != "previous" {
			t.Fatalf("conflict at %s replaced %s: %v", last, first, err)
		}
	}
}

func TestUnitCLIRejectsOutputConflictBeforeObservation(t *testing.T) {
	o, k, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	o.ReportDirectory = t.TempDir()
	o.ReportFormats = []string{ReportFormatHTML}
	if err := os.Mkdir(filepath.Join(o.ReportDirectory, "report.html"), 0700); err != nil {
		t.Fatal(err)
	}
	viaNewDirectory := filepath.Join(o.ReportDirectory, "new") + string(os.PathSeparator) + ".."
	for _, dir := range []string{o.ReportDirectory, viaNewDirectory} {
		o.ReportDirectory = dir
		if reports, err := runAll(t.Context(), defaults(o), true); err == nil || len(reports) != 0 || len(k.Actions()) != 0 {
			t.Fatalf("CLI observed a cluster despite an output conflict: %v", err)
		}
	}
	if _, err := RunAll(t.Context(), o); err != nil {
		t.Fatalf("in-memory run required a writable output: %v", err)
	}
}

func TestUnitCLIRejectsUnusableOutputDirectoryBeforeObservation(t *testing.T) {
	o, k, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	dir := t.TempDir()
	o.ReportDirectory = filepath.Join(dir, "reports")
	if err := os.Symlink(filepath.Join(dir, "missing"), o.ReportDirectory); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if reports, err := runAll(t.Context(), defaults(o), true); err == nil || len(reports) != 0 || len(k.Actions()) != 0 {
		t.Fatalf("CLI attempted observation with a dangling output directory symlink: %v", err)
	}
}

func TestUnitReportDirectoryKeepsWindowsDriveRelativePaths(t *testing.T) {
	drive := filepath.VolumeName(t.TempDir())
	if !strings.HasSuffix(drive, ":") {
		t.Skip("requires a Windows drive")
	}
	base, err := reportBase(reportDirectoryPath(drive), nil, false, "")
	if err != nil || filepath.Clean(base) != drive+"report" {
		t.Fatalf("unexpected drive-relative report path %q: %v", base, err)
	}
}

func TestUnitReportDirectoryResolvesParentAfterSymlink(t *testing.T) {
	dir := t.TempDir()
	destination := filepath.Join(dir, "destination")
	child := filepath.Join(destination, "child")
	if err := os.MkdirAll(child, 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(child, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	previous := filepath.Join(dir, "report.yaml")
	if err := os.WriteFile(previous, []byte("unrelated"), 0600); err != nil {
		t.Fatal(err)
	}
	o, _, _ := sampleOptions(sampleProfile("a", testInventory, "id-a"))
	o.ReportDirectory = link + string(os.PathSeparator) + ".."
	parent, err := os.Stat(o.ReportDirectory)
	if err != nil {
		t.Fatal(err)
	}
	target, err := os.Stat(destination)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(parent, target) {
		t.Skip("filesystem resolves .. before following the symlink")
	}
	o.ReportFormats = []string{ReportFormatYAML}
	reports, err := runAll(t.Context(), defaults(o), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeReports(o.ReportDirectory, o.ReportFormats, false, reports); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(previous); err != nil || string(data) != "unrelated" {
		t.Fatal("overwrote the report in the parent of the symlink")
	}
	var matrix bytes.Buffer
	if err := GenerateMatrix(o.ReportDirectory, &matrix); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(matrix.String(), "[YAML](report.yaml)") {
		t.Fatalf("matrix did not include the report at its relative path: %s", matrix.String())
	}
}

func TestUnitHTMLFailureStillWritesYAML(t *testing.T) {
	original := htmlReport
	t.Cleanup(func() { htmlReport = original })
	htmlReport = template.New("incomplete")

	dir := t.TempDir()
	r := completeReport(t)
	formats := []string{ReportFormatHTML, ReportFormatYAML, ReportFormatHTML}
	err := WriteReports(dir, formats, false, r)
	if err == nil || strings.Count(err.Error(), "report.html") != 1 {
		t.Fatalf("expected one HTML error for repeated format, got %v", err)
	}
	if got, err := ReadReport(filepath.Join(dir, "report.yaml")); err != nil || got.Date != r.Date {
		t.Fatalf("expected YAML for the current run, got date %q, err=%v", got.Date, err)
	}
}

func TestUnitWriteReportsReplacesLinkWithoutFollowingIt(t *testing.T) {
	dir := t.TempDir()
	path, target := filepath.Join(dir, "report.yaml"), filepath.Join(dir, "archive.yaml")
	if err := os.WriteFile(target, []byte("archive"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := WriteReports(dir, []string{ReportFormatYAML}, false, completeReport(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadReport(path); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "archive" {
		t.Fatal("replacing the report changed the link target")
	}
}

func TestUnitMatrixSeparatesProfilesSharingAnAPIVersion(t *testing.T) {
	o, _, _ := decisionOptions(t, sampleDecision("d", testScheduler))
	o.APIs = []string{ClusterProfileAPI, PlacementDecisionAPI}
	o.ReportPerAPI = true
	reports, err := RunAll(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for _, r := range reports {
		if err := WriteReports(dir, []string{ReportFormatYAML}, true, r); err != nil {
			t.Fatal(err)
		}
	}
	var out bytes.Buffer
	if err := GenerateMatrix(dir, &out); err != nil {
		t.Fatal(err)
	}
	tables := strings.Split(out.String(), "\n## ")
	if len(tables) != 3 {
		t.Fatalf("expected separate profile tables:\n%s", out.String())
	}
	for i, tc := range []struct{ profile, column, namespace, filter, file string }{
		{ProducerProfile, "Inventory", testInventory, testManager, "report-clusterprofile.yaml"},
		{PlacementDecisionProducerProfile, "Decision namespace", testDecisions, testScheduler,
			"report-placementdecision.yaml"},
	} {
		heading, table, _ := strings.Cut(tables[i+1], "\n")
		if !strings.Contains(heading, tc.profile) || !strings.Contains(table, "| "+tc.column+" |") ||
			!strings.Contains(table, "| "+tc.namespace+" | `\""+tc.filter+"\"` |") || !strings.Contains(table, tc.file) ||
			strings.Count(table, "[YAML]") != 1 {
			t.Errorf("wrong heading or results for %s:\n%s", tc.profile, tables[i+1])
		}
	}
}

func TestUnitMatrixPreservesLiteralFilters(t *testing.T) {
	dir := t.TempDir()
	for name, want := range map[string]string{
		"east coast":  "`\"east coast\"`",
		"east  coast": "`\"east\\x20\\x20coast\"`",
		"east":        "`\"east\"`",
		" east ":      "`\"\\x20east\\x20\"`",
		"*east*":      "`\"*east*\"`",
		"a`|b":        "`\"a\\x60\\x7cb\"`",
		"":            "",
	} {
		o, _, _ := decisionOptions(t, sampleDecision("d", name))
		o.SchedulerName = name
		r, err := Run(t.Context(), o)
		if err != nil {
			t.Fatal(err)
		}
		if err := WriteReports(dir, []string{ReportFormatYAML}, false, r); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if err := GenerateMatrix(dir, &out); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(out.String(), "| "+testDecisions+" | "+want+" |") {
			t.Errorf("ambiguous filter %q: %s", name, out.String())
		}
	}
}

func TestUnitMatrixComparabilityAndPartial(t *testing.T) {
	root := t.TempDir()
	first := completeReport(t)
	second := completeReport(t)
	second.Implementation.Project = testOther
	second.Implementation.Mode = "prod-__eu__-fleet"
	second.Suite.Revision = strings.Repeat("c", 40)
	second.Profiles[0].Tests[0].Outcome = Skipped
	second.Profiles[0].Tests[0].Message = "not executed"
	finish(&second)
	for name, r := range map[string]ConformanceReport{"first": first, "second": second} {
		if err := WriteReports(filepath.Join(root, name), []string{ReportFormatYAML}, false, r); err != nil {
			t.Fatal(err)
		}
	}
	var out bytes.Buffer
	if err := GenerateMatrix(root, &out); err != nil {
		t.Fatal(err)
	}
	s := out.String()
	if strings.Count(s, "\n\n## multicluster.x-k8s.io/v1alpha2") != 2 || !strings.Contains(s, "| partial |") ||
		!strings.Contains(s, "| success |") ||
		!strings.Contains(s, "| Result | Inventory |") || !strings.Contains(s, "`\"prod-__eu__-fleet\"`") ||
		!strings.Contains(s, "first/report.yaml") {
		t.Fatalf("unexpected matrix:\n%s", s)
	}
	second.Profiles[0].Tests[0].Outcome = Failed
	second.Profiles[0].Tests[0].Message = "violated"
	finish(&second)
	if err := WriteReports(filepath.Join(root, "second"), []string{ReportFormatYAML}, false, second); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := GenerateMatrix(root, &out); err == nil || out.Len() != 0 {
		t.Fatal("invalid matrix produced partial output")
	}
}

func TestUnitReadReportRejectsAmbiguousDocuments(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "report.yaml")
	for _, data := range []string{
		"unknownField: true\n",
		"apiVersion: one\napiVersion: two\n",
		"apiVersion: one\n---\napiVersion: two\n",
	} {
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := ReadReport(path); err == nil {
			t.Fatalf("accepted ambiguous report %q", data)
		}
	}
}

func TestUnitPerAPIOutputRejectsUnknownProfileOrMismatchedAPI(t *testing.T) {
	for _, profile := range []ProfileReport{
		{Name: ProducerProfile, API: "UnknownAPI"},
		{Name: ProducerProfile, API: PlacementDecisionAPI},
		{Name: "UNKNOWN-PROFILE", API: ClusterProfileAPI},
	} {
		dir := t.TempDir()
		r := ConformanceReport{Profiles: []ProfileReport{profile}}
		if err := WriteReports(dir, []string{ReportFormatYAML}, true, r); err == nil {
			t.Fatalf("accepted profile %q and API %q", profile.Name, profile.API)
		}
		files, err := os.ReadDir(dir)
		if err != nil || len(files) != 0 {
			t.Fatalf("unexpected report output: %v, err=%v", files, err)
		}
	}
}

func TestUnitHTMLReportIdentifiesPlacementDecisionOnSetupFailure(t *testing.T) {
	o, _, _ := decisionOptions(t)
	o.DecisionNamespace = ""
	r, err := Run(context.Background(), o)
	if err == nil {
		t.Fatal("expected a setup error")
	}
	dir := t.TempDir()
	if err := WriteReports(dir, []string{ReportFormatHTML}, false, r); err != nil {
		t.Fatal(err)
	}
	html, err := os.ReadFile(filepath.Join(dir, "report.html"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(html), "Scheduler filter:") || strings.Contains(string(html), "Manager filter:") ||
		strings.Contains(string(html), "registration lifecycle") {
		t.Error("setup failure report uses ClusterProfile metadata")
	}
}
