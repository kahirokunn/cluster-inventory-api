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
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestUnitCLIValidatesBeforeObservation(t *testing.T) {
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
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) ([]byte, error) {
		cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestConformance$",
			"--namespace="+testInventory, "--report-dir="+dir, "--report-format=yaml")
		cmd.Dir = dir
		cmd.Args = append(cmd.Args, args...)
		cmd.Env = append(os.Environ(), "HOME="+dir, "KUBECONFIG="+filepath.Join(dir, "missing"),
			"KUBERNETES_MASTER="+server.URL, "KUBERNETES_SERVICE_HOST=", "KUBERNETES_SERVICE_PORT=")
		return cmd.CombinedOutput()
	}
	reject := func(reason string, args ...string) {
		t.Helper()
		out, err := run(args...)
		data, readErr := os.ReadFile(path)
		if err == nil || !strings.Contains(string(out), reason) || hits.Load() != 0 || readErr != nil ||
			string(data) != previous {
			t.Fatalf("%v: requests=%d, exit=%v, read=%v, output=%s", args, hits.Load(), err, readErr, out)
		}
	}
	reject(`unexpected positional argument "PlacementDecision"`,
		"--apis=ClusterProfile,", "PlacementDecision", "--kubeconfig=missing")
	reject("missing value", "--mode", "--context=missing")
	reject("missing value", "--scheduler-name", "-kubeconfig=missing")
	reject("missing value", "--mode", "--help")
	reject("missing value", "--mode", "-help")
	reject("missing value", "--ginkgo.label-filter", "--context=missing")
	reject("missing value", "--contact", "-h")
	reject("missing value", "--project", "--")
	reject("missing value", "--mode", "--unknown=value")
	reject("no checks selected", "--test-filter=Optional", "--ginkgo.label-filter=Required")
	reject("no checks selected", "--ginkgo.label-filter=NoSuchCheck")
	reject("submission runs cannot filter checks", "--run-mode=submission", "--ginkgo.label-filter=Required")
	for _, arg := range []string{
		"--kubeconfig=", "--context=", "--timeout=0s", "--report-dir=", "--run-mode=",
		"--mode=", "--suite-version=", "--apis=", "--profiles=", "--report-format=",
	} {
		reject("invalid value", arg)
	}

	for _, args := range [][]string{
		{"--ginkgo.label-filter=Required"},
		{"--test-filter=Optional || Required", "--ginkgo.label-filter=Required"},
		{"--test-filter=Required", "--ginkgo.label-filter=Required || Optional"},
	} {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		out, err := run(append(args, "--mode=--context=local")...)
		if err != nil {
			t.Fatalf("%v: %v, output=%s", args, err, out)
		}
		report, err := ReadReport(path)
		if err != nil || report.Implementation.Mode != "--context=local" {
			t.Fatalf("lost inline mode: %v, %v", report.Implementation.Mode, err)
		}
		for _, check := range report.Profiles[0].Tests {
			wantSelected := check.Feature == ""
			if selected := check.Message != excludedByFilter; selected != wantSelected {
				t.Fatalf("%v: %s selected=%v, want %v", args, check.ID, selected, wantSelected)
			}
		}
	}
}
