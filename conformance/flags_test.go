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
	"errors"
	"flag"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/spf13/pflag"
	"k8s.io/client-go/rest"
)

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
