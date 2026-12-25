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

package cli

import (
	"bytes"
	"errors"
	"flag"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/cluster-inventory-api/conformance"
)

func TestUnitExplicitEmptyListsDoNotSelectDefaults(t *testing.T) {
	for _, name := range []string{"apis", "profiles", "report-format"} {
		fs := flag.NewFlagSet("observer", flag.ContinueOnError)
		registerFlags(fs, &conformance.Options{})
		for _, value := range []string{"", " ", ",", " , , "} {
			if err := fs.Set(name, value); err == nil {
				t.Errorf("accepted --%s=%q", name, value)
			}
		}
	}
}

func TestUnitExplicitFlagsCannotFallBackToDefaults(t *testing.T) {
	var o conformance.Options
	fs := flag.NewFlagSet("observer", flag.ContinueOnError)
	registerFlags(fs, &o)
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
		o.RunMode != conformance.Submission || o.Implementation.Mode != "regional" ||
		o.Suite.Version != "v1" || o.Timeout != 2*time.Minute {
		t.Fatal("explicit flags did not replace defaults")
	}
}

func TestUnitLegacyFilterWithoutGinkgo(t *testing.T) {
	fs := flag.NewFlagSet("observer", flag.ContinueOnError)
	var o conformance.Options
	registerFlags(fs, &o)
	if err := fs.Parse([]string{"--ginkgo.v", "--ginkgo.label-filter=Required"}); err != nil {
		t.Fatal(err)
	}
	if got := runnerOptions(fs, o).TestFilter; got != "Required" {
		t.Fatalf("legacy filter = %q, want Required", got)
	}
}

func TestUnitFlagHelp(t *testing.T) {
	fs := flag.NewFlagSet("observer", flag.ContinueOnError)
	var output bytes.Buffer
	fs.SetOutput(&output)
	registerFlags(fs, &conformance.Options{})
	if err := fs.Parse([]string{"-help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help error: %v", err)
	}
	if output.Len() == 0 || strings.Contains(output.String(), "panic calling String") {
		t.Fatalf("invalid help output: %s", output.String())
	}
}
