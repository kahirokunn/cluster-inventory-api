# Conformance

Cluster manager developers use this suite to test the ClusterProfile objects
produced by their implementation, and scheduler developers use it to test the
PlacementDecision objects they publish. The suite observes a running cluster and
generates HTML and YAML reports. Each report identifies the
implementation, suite, specification, and API revisions used for that run.

## Table of Contents

- [Conformance Tests](#conformance-tests)
  - [ClusterProfile Producer](#clusterprofile-producer)
  - [PlacementDecision Producer](#placementdecision-producer)
  - [Running Tests](#running-tests)
  - [Integrating the Suite](#integrating-the-suite)
  - [Interpreting Results](#interpreting-results)
  - [Compiling Conformance tests](#compiling-conformance-tests)
  - [Conformance Profiles](#conformance-profiles)
- [Conformance Reports](#conformance-reports)
- [Contributing to Conformance](#contributing-to-conformance)

## Conformance Tests

The suite provides one conformance profile per API. Each profile checks the
objects an implementation produces against a requirement catalog pinned to a
fixed KEP revision. Required checks cover KEP MUST requirements; Optional checks
cover capabilities an implementation can claim through `--supported-features`.

| Profile | API in `multicluster.x-k8s.io/v1alpha2` | Implementation under test | Specification |
| --- | --- | --- | --- |
| [`CLUSTERPROFILE-PRODUCER`](#clusterprofile-producer) | `ClusterProfile` | Cluster managers | [KEP-4322](https://github.com/kubernetes/enhancements/blob/3300d87b960c22051c66f1d1072e424a5cda5b5d/keps/sig-multicluster/4322-cluster-inventory/README.md) |
| [`PLACEMENTDECISION-PRODUCER`](#placementdecision-producer) | `PlacementDecision` | Schedulers | [KEP-5313](https://github.com/kubernetes/enhancements/blob/a6d15526d6383230e2d17cd4af9f7e783b581cbb/keps/sig-multicluster/5313-placement-decision-api/README.md) |

Every profile checks a snapshot of output conventions: it lists objects once and
never creates, updates, or deletes them. CRD schema validation is covered by this
repository's integration tests.

### ClusterProfile Producer

This profile observes the ClusterProfiles a cluster manager publishes in the
selected inventory namespace.

| Checks | Objects inspected | Requirement |
| --- | --- | --- |
| API availability and namespace scope | API discovery and access to the selected inventory | Required |
| Registered-cluster representation | Profiles selected by `spec.clusterManager.name` | At least one; an exact count when supplied by the runner |
| Cluster manager label value | Selected profiles carrying `x-k8s.io/cluster-manager` | Equals `spec.clusterManager.name` when present |
| Inventory member ID value | Selected profiles carrying `multicluster.x-k8s.io/inventory-member-id` | Non-empty when present |
| Member uniqueness | All profiles in the namespace, including other managers | No repeated non-empty ID; missing IDs leave uniqueness unverified |
| Optional capabilities | Selected profiles | Reported individually; required for success when claimed |

The same member ID in another namespace belongs to another inventory and is
not a duplicate in this inventory. A duplicate is reported even when other
profiles omit IDs. The expected count does not establish a correspondence
between registered member clusters and individual profiles; the implementation's
test setup must establish that correspondence.

#### Out of scope for ClusterProfile

- Registration lifecycle, credentials, and property propagation from member-cluster sources.
- Member-state truth: condition presence does not verify cluster health, and a
  non-empty version does not verify the member's actual version.
- Consumer behavior.

### PlacementDecision Producer

This profile observes the PlacementDecisions a scheduler publishes in the
selected decision namespace. A decision can span multiple slices with the same
`multicluster.x-k8s.io/decision-key`. With `--scheduler-name`, one matching slice
selects all slices with that key and revision, including slices that omit
`schedulerName` or report a different name. A duplicate target or a dangling
reference in any of those slices fails the corresponding check. In a shared
namespace the result describes the selected decisions, which may include
slices from several schedulers.

A slice without a key must match the scheduler name itself. If both fields
are absent, the filter cannot attribute the slice to a scheduler. The key
check counts these exclusions. A positive index proves that the slice needs
a key, so the report names it and changes an otherwise passing key check to
`skipped`. In a shared namespace this can make the result `partial` even if
another scheduler published the slice.
An empty filter selects every slice in the namespace. A scheduler filter
containing only whitespace is invalid.

During a reschedule, the suite looks for earlier indexes under the same key
in all selected revisions. An unselected revision can explain an earlier
index only if none of its slices names a scheduler. For example, A publishes
indexes 0 and 2 in one revision. In another revision, index 0 names B and
index 1 omits the name. With `--scheduler-name A`, the suite still reports
the gap at index 1. Both slices belong to B's revision and neither counts
as unattributed.

If the second revision names no scheduler, index 1 can satisfy the key
check. Ordering within A's revision remains unverified. Without an ordering
claim, an otherwise passing run can succeed. Only selected slices add
references to check. The key and scheduler name checks count slices that
cannot be attributed to any scheduler. The key check also names those
that contribute to the sequence starting at index 0 for a selected key.
The `SchedulerName` check covers selected slices only. To check that every
slice identifies its scheduler, use a dedicated namespace and omit
`--scheduler-name`. A filter can exclude an entire unnamed decision.

The suite checks
target uniqueness and slice ordering within each key and `multicluster.x-k8s.io/decision-revision`,
so the same ClusterProfile can appear in both the old and new results. KEP-5313 names
`decision-revision` once, as a value consumers SHOULD group slices by. It does not define the
label or ask producers to set it, so the suite treats slices with equal values as one revision,
as the scheduler published them.

| Checks | Objects inspected | Requirement |
| --- | --- | --- |
| API availability and namespace scope | API discovery and access to the decision namespace | Required |
| ClusterProfile reference resolution | Every `clusterProfileRef`, in the namespace it names or else the decision's own | Names an existing ClusterProfile |
| ClusterProfile reference uniqueness | All slices of a decision | Each ClusterProfile listed at most once |
| Decision key correlation | Published keys and indexes | All slices of a multi-slice decision share the same non-empty `decision-key` |
| Optional capabilities | Selected decisions | Reported individually; required for success when claimed |

The suite lists decisions and referenced ClusterProfiles separately. Changes
between those reads can look like missing references. Use stable test data.
Each referenced namespace requires a separate list request, so large runs
may need a longer `--timeout`. This budget covers all selected profiles.
Allow extra time in the Go test timeout for report output. For example,
use `go test -timeout 3m` with `-args --timeout 2m`. The runner reserves
10% of the remaining Go test time, up to one second, for writing reports.

An empty `decisions: []` is a valid scheduling result. It has no missing or
duplicate references. If there are no PlacementDecision objects at all,
the suite reports `unknown` for the decision checks.

A single-slice decision needs neither label. A positive `decision-index` proves
that a slice belongs to a multi-slice decision, so an empty or missing key on
that slice fails the check. If key `job` has indexes 0 and 2 and the observer
cannot identify slice 1 with that key, the check is skipped. This gives an
otherwise passing report a partial result even when ordering is unclaimed.

Only `DeterministicSliceNames` groups slices by name as well as by key. Within
one revision, a consumer grouping by name would combine `job-0` and `job-1`
even if their `decision-key` values were `east` and `west`. The naming check
reports this conflict as `not-supported` even when only one slice matches
`--scheduler-name`. Names such as `job-0` and `job-00` also collide even
when one slice is unkeyed. A consumer of a selected name base sees every
alias in that revision, including collisions between two unselected slices.
Only selected slices have their suffixes checked against their own index
labels. Two slices with different non-empty `placement-key`
values also conflict if at least one of them lacks a decision key. When a key
is missing and no conflict can be established, the check is skipped. The naming result
affects the overall result only when the scheduler claims the feature.

#### Out of scope for PlacementDecision

- Similarly named objects alone do not show that slices belong to the same decision,
  so names are used only by the `DeterministicSliceNames` check.
- Lifecycle over time: creating or deleting slices as decisions change, and
  deleting every slice when a decision ends.
- Consumer behavior, including treating decisions as read only.
- Stable ordering of `decisions` to reduce churn.
- Decision groups, proposed in
  [enhancements#6452](https://github.com/kubernetes/enhancements/pull/6452) and not
  part of the pinned revision.

### Running Tests

#### Prerequisites

- Use a checkout containing the `conformance` module and the Go version required
  by its `go.mod`. Record the suite revision for repeatable runs.
- Install the implementation and its ClusterProfile CRD on the inventory cluster.
- Register member clusters using the implementation's own mechanism, select the
  inventory to test, and wait for the implementation to publish their profiles.
- For PlacementDecision tests, run the scheduler and wait for it to publish its
  decisions to the namespace under test.
- Provide a kubeconfig with permission to perform Kubernetes API discovery and to
  list all ClusterProfiles in the inventory namespace. For PlacementDecision
  tests, it also needs to list PlacementDecisions in the decision namespace and
  ClusterProfiles in every namespace those decisions reference. The suite also
  reads each selected namespace to catch configuration errors, but tolerates a
  forbidden namespace read.

Cluster registration, inventory selection, and readiness are implementation
preconditions. The suite does not create, update, or delete ClusterProfiles and
does not operate on member clusters.

#### ClusterProfile Tests

The following example observes two registered members of `fleet-manager` in
`fleet-system`. Replace the kubeconfig, context, namespace, manager, count, and
claimed features with those of your implementation. Run from this repository's
root directory:

```sh
cd conformance
REPORT_DIR=$(mktemp -d)
go test -count=1 -run '^TestConformance$' -v . -args \
    --kubeconfig /absolute/path/hub.kubeconfig \
    --context inventory-hub \
    --namespace fleet-system \
    --cluster-manager fleet-manager \
    --expected-clusters 2 \
    --supported-features ClusterManagerLabel,InventoryMemberID,InventoryMemberUniqueness \
    --report-format html,yaml \
    --report-dir "$REPORT_DIR"
```

This is a development run. Open `$REPORT_DIR/report.html` to inspect the checks;
`$REPORT_DIR/report.yaml` contains the same results in machine-readable form.
`-count=1` disables Go test caching so each invocation observes the cluster again.
The root `make test-conformance` target also accepts observer flags through
`CONFORMANCE_ARGS`; relative paths passed to it resolve from `conformance/`.

#### PlacementDecision Tests

Select the PlacementDecision API and the namespace the scheduler publishes to.
This example selects decision revisions with a slice published by
`fleet-scheduler` as described in [PlacementDecision Producer](#placementdecision-producer).

```sh
cd conformance
REPORT_DIR=$(mktemp -d)
go test -count=1 -run '^TestConformance$' -v . -args \
    --kubeconfig /absolute/path/hub.kubeconfig \
    --context inventory-hub \
    --apis PlacementDecision \
    --decision-namespace fleet-system \
    --scheduler-name fleet-scheduler \
    --report-format html,yaml \
    --report-output per-api \
    --report-dir "$REPORT_DIR"
```

To run both profiles in one invocation, pass `--apis ClusterProfile,PlacementDecision`
with the inputs of both and `--report-output per-api`. Each profile writes its own
report, so a run that selects more than one profile requires per-API output.

#### Supported Features

Claim only capabilities the implementation supplies. Unclaimed Optional checks
remain visible in reports but do not affect the overall result.

ClusterProfile features:

| Feature | What the suite checks |
| --- | --- |
| `ClusterManagerLabel` | The cluster manager label is present on selected profiles |
| `InventoryMemberID` | Selected profiles provide a non-empty inventory member ID |
| `InventoryMemberUniqueness` | Non-empty member IDs occur at most once across the inventory; missing IDs leave the check incomplete |
| `ControlPlaneHealthy` | Selected profiles contain the `ControlPlaneHealthy` condition |
| `Joined` | Selected profiles contain the `Joined` condition |
| `KubernetesVersion` | Selected profiles report a non-empty Kubernetes version |

`InventoryMemberUniqueness` also requires claiming `InventoryMemberID`. Its check
covers all profiles in the namespace, including profiles belonging to other
cluster managers. Supplying `--cluster-manager` does not narrow that check.

PlacementDecision features:

| Feature | What the suite checks |
| --- | --- |
| `OrderedDecisionSlices` | At least one revision contains multiple indexed slices. In a revision using `decision-index`, every slice has one and the values run 0, 1, 2, ... without gaps or duplicates. |
| `WorkloadScopedDecisions` | At least one decision uses `placement-key`. Within each decision using it, every slice carries the same non-empty value. Independent decisions can omit the label. |
| `SchedulerName` | Every selected slice reports a non-blank `schedulerName`. This checks presence. Slices in the same revision may name different schedulers. |
| `DecisionReason` | Every decision entry reports a non-blank `reason`. The check is skipped if all observed slices are empty. |
| `DeterministicSliceNames` | Within a decision revision, slice names share a base and identify distinct decimal indexes. For example, `job-001` matches a `decision-index` of `1`. A second slice named `job-1` would identify the same position. |

The naming check ignores a single-slice decision such as `app-last` when it has
neither a numeric suffix nor a `decision-index` label. If that leaves no names
to verify, the check is skipped. An otherwise passing run is then `partial`
when the scheduler claims `DeterministicSliceNames`.

Ordering deviations affect the overall result when the scheduler claims
`OrderedDecisionSlices`. A single slice at index 0 leaves ordering unverified.
During a reschedule, the observer skips the ordering check if another
revision accounts for the missing indexes under the
[selection rules](#placementdecision-producer). Duplicate indexes within
one revision still fail.

#### Suite Level Options

| Option | Meaning |
| --- | --- |
| `--kubeconfig`, `--context` | Connection to the inventory cluster; standard Kubernetes loading rules apply when omitted |
| `--namespace` | Inventory namespace, required when the ClusterProfile profile runs |
| `--cluster-manager` | Exact match on `spec.clusterManager.name`, including names such as `-legacy-manager` stored via `v1alpha1`. Empty selects all managers. Whitespace alone is invalid. |
| `--expected-clusters` | Zero requires at least one selected profile; a positive value requires exactly that number |
| `--decision-namespace` | Namespace where the scheduler publishes PlacementDecisions, required when that profile runs |
| `--scheduler-name` | Select revisions containing a matching slice, including all slices with that key and revision. Empty or omitted selects all schedulers. |
| `--apis`, `--profiles` | API/profile selection: `ClusterProfile`, `PlacementDecision` and `CLUSTERPROFILE-PRODUCER`, `PLACEMENTDECISION-PRODUCER`; defaults to the ClusterProfile producer |
| `--supported-features` | Comma-separated Optional capabilities claimed by the implementation |
| `--test-filter` | Development-only label expression using check IDs, API/profile names, Required, Optional, or features |
| `--run-mode` | `development` (default) or `submission` |
| `--timeout` | Shared deadline for all selected API observations, 30 seconds by default |
| `--report-dir` | Output directory; defaults to the working directory |
| `--report-format` | `html`, `yaml`, or both; defaults to `html` |
| `--report-output` | `single` (default) or `per-api`; more than one selected profile requires `per-api` |

Omit both selectors to run only the ClusterProfile producer. Setting
`--decision-namespace` or `--scheduler-name` alone does not select PlacementDecision.
`TestConformance` rejects positional arguments. Go stops parsing flags at
the first one, so pass each list as one argument, for example
`--apis=ClusterProfile,PlacementDecision`. The test rejects a separate
value starting with `--`, a registered flag such as `-context=local`, or
a help flag such as `-h` or `-help`. This also covers custom Go flags
registered by the test binary. Use `=` to pass a literal value that looks
like a flag, as in `--mode=--context=local` or `--extra-arg=--verbose`.
An empty `--apis`, `--profiles` or `--report-format` list fails the run, as do unknown
APIs, profiles, or features. A claimed feature must belong to a selected profile.
An empty `--supported-features` list claims no optional capabilities.

For a specific cluster, pass `--kubeconfig` or `--context`. Omitting both
keeps the existing client-go defaults. If no configuration supplies a
server, this can select `KUBERNETES_MASTER` or `http://localhost:8080`.
A test running in a Pod can pass `rest.InClusterConfig()` through
`Options.Config` to use its service account.

If you supply either connection flag, the selected context must identify
a cluster with a server address. A server URL can include a path prefix
such as `/clusters/west`. The suite rejects queries, fragments and paths
that client-go would rewrite, such as `/clusters/east%2Fwest`, repeated
slashes or `..` segments. With or without those flags, any cluster or user
named by the selected context must exist in the configuration.
Use HTTPS for a kubeconfig user with credentials, including when the
server comes from `KUBERNETES_MASTER`. Over HTTP, client-go would omit those
credentials. Supply a client certificate and key together, and a username
with any password.
Use a regular file containing a single non-empty token, even if you also
provide an inline token. An inline kubeconfig token must contain no
whitespace. A token file may end with a newline. Client-go copies the file
into `rest.Config.BearerToken` when loading it. With `BearerTokenFile` set,
the suite trims a verbatim copy of the current file. It also accepts one
final LF or CRLF on a cached token because the file can rotate between
loading the configuration and running the suite.
The suite rejects pipes because client-go reads the file again on refresh.
A direct `rest.Config` with credentials also requires HTTPS. A bare
`host:port` without TLS settings can default to HTTP. Use a server URL
such as `https://hub.example:6443` when supplying a token.
The suite does not fall back to a default server or in-cluster credentials for an
incomplete selection. Downstream users can supply
[their own defaults](#integrating-the-suite).
Omit `--context` to use the current context. The CLI rejects explicitly
blank values for both `--context` and `--kubeconfig`.
To use the defaults for `--report-dir`, `--run-mode`, `--mode`,
`--suite-version` or `--timeout`, omit those flags as well. The suite rejects
explicit blank values for these flags and non-positive timeouts.
For example, `--report-dir "$REPORT_DIR"` fails if the variable is empty
so the suite cannot accidentally replace reports in the working directory.
Omitting `--suite-version` records `development`. Submissions still require
`--suite-revision` to identify the exact source commit.

During development, `--test-filter` matches checks
across the selected profiles. For example, when both APIs are selected,
`--test-filter PlacementDecision` observes only PlacementDecisions and writes
only their report. Files from earlier runs for excluded profiles remain
unchanged. No match across the selection fails the run.
Use Go test `-v` to control verbosity. Use
`go test -run '^TestConformance$' . -args -help` from `conformance/` for all flags,
including implementation and suite metadata.

### Integrating the Suite

The suite is a separate Go module. Implementations can import it into their own
Go tests or a separate test module to keep test dependencies outside the runtime
dependency graph.

Choose a publicly fetchable commit containing the conformance module and set
`SUITE_REVISION` to its full commit hash. From your test module, pin that revision:

```sh
go get sigs.k8s.io/cluster-inventory-api/conformance@"$SUITE_REVISION"
```

The API module and conformance module are versioned separately. An API release
alone does not identify the suite used to test an implementation. A local
workspace or replacement can be used for suite development; reports must identify
the actual suite source, as described in the [submission guide](reports/README.md).

Add the following entry point in `conformance_test.go`:

```go
package conformance_test

import (
	"testing"

	"sigs.k8s.io/cluster-inventory-api/conformance"
)

func TestMain(m *testing.M) {
	conformance.RegisterPlacementDecisionFlags()
	m.Run()
}

func TestClusterInventoryConformance(t *testing.T) {
	conformance.TestConformance(t)
}
```

Importing the suite registers the ClusterProfile and shared flags on
`flag.CommandLine`. Redeclaring a flag such as `--namespace` or
`--kubeconfig` on that set after import causes a Go flag redefinition
panic. Reuse the registered flags or bind your own on a separate FlagSet.
Go parses [shared flags](#suite-level-options) even when the test filter
excludes conformance. Invalid flag values such as `--kubeconfig=` stop
the whole test binary before any test runs.
If a framework owns `--kubeconfig`, `TestConformance`
reads its current path after `TestMain` setup.
If setup also uses controller-runtime, note that `config.GetConfig()` does
not read the suite's `--context`. A controller-runtime import that finds
an existing `--kubeconfig` flag can copy its default before parsing and
miss a later explicit path. When using the suite's connection flags,
let the suite load the selected context. Leave `Options.Config` unset.

For PlacementDecision tests, call `RegisterPlacementDecisionFlags` in
`TestMain` before `flag.Set`, `pflag.AddGoFlagSet`, parsing flags or calling
`m.Run()`.
Importing the suite alone leaves `--decision-namespace` and
`--scheduler-name` available to the scheduler.
If `--scheduler-name` or `--decision-namespace` already exists,
`TestConformance` uses its parsed value, including its default when omitted.
For custom scheduler flags, the suite reads a string (including named
string types) from `flag.Getter` when available. Otherwise, `String()`
must expose the selection. Without registration, an unreadable flag can
stop a PlacementDecision run even if omitted. The suite cannot tell
whether another parser set the flag.
For `flag.Func` callbacks, registration captures
the argument, including an explicit empty scheduler name.
Leave Go test argument parsing to `m.Run()` as shown above.
If your test binary handles positional arguments or uses a different
parser, pass explicit options to `RunConformance(t, options)`. Omit
`TestMain` for ClusterProfile-only tests.

Run this test with `go test -count=1 -run '^TestClusterInventoryConformance$' -v .`,
passing the observer flags after `-args` as in [Running Tests](#running-tests).
Use a fresh `--report-dir` for each CI run so a failed invocation cannot
publish an earlier run's reports as its artifacts.

For programmatic configuration, `RunConformance(t, options)` accepts per-run
`Options`, including connection settings or explicit clients. Use named fields
in `Options` literals. Choose one source for the connection.

- To use `--kubeconfig` or `--context`, pass the parsed options directly.
- To reuse a REST configuration from setup, set `Options.Config` with a
  server host and omit both connection flags. The suite cannot verify
  which context was used to build an existing REST configuration.
  Check the server and credentials in setup before passing that configuration.
- If you supply both clients, omit `Config`, `Kubeconfig` and `Context`.
  With just one client, the suite builds the other from the selected
  source. Make sure both clients point to the same cluster.

The suite rejects connection settings it would otherwise ignore before
making requests or writing reports.

`Run(ctx, options)` returns a typed report and an error without invoking
Go test failure handlers.
`RunAll(ctx, options)` returns one report per matching profile once
observation starts. It returns a nil slice and an error if validation
or client initialization fails, or if the run is canceled before observation.
Check the slice length before indexing it.
In Go, nil and empty `Options.APIs` and
`Options.Profiles` slices both mean that selector is unset.

If observation stops early, use `errors.Is(err, context.Canceled)` or
`errors.Is(err, context.DeadlineExceeded)` to distinguish cancellation from a
timeout. A custom cancellation cause is also available through `errors.Is`.
The report retains completed checks. For injected discovery methods that
take no context, the suite ignores results returned after cancellation.
In a multi-profile run, the error identifies the affected profiles.
The shared deadline includes `/version`. If that request fails or returns
a blank `gitVersion` while time remains, development runs log a warning
and continue. Submissions retain version lookup errors
alongside later observation failures. Exhausting the run deadline stops
further requests. Once observation has started, the CLI writes a report
for each selected profile. A profile that could not start before the
deadline gets an `unknown` report, replacing any previous run at that path.

The deadline includes loading kubeconfig, initializing the HTTP client and
waiting for credentials. If client initialization cannot finish, the suite
leaves earlier reports untouched. For exec authentication, setup checks
that the command is available. A plugin that runs but fails to return
credentials causes an observation error. A blocked file read or credential plugin
may continue in the background. A plugin that keeps the test's stderr
open can delay the exit of `go test` even after the report has been written.
Configure a plugin timeout to bound its lifetime.
Injected clients, custom HTTP transports and custom authentication
providers must honor request cancellation, including during credential refresh.

If `Run` receives invalid selectors, multiple profiles or invalid shared
options, cannot initialize the clients, is canceled before observation,
or matches no checks, it returns
check diagnostics without a profile name or API.
`WriteReports` rejects these diagnostics.
For profile-specific setup errors, such as a missing decision namespace,
`Run` returns a diagnostic report that the caller can choose to write.
Selected checks are `unknown` and checks excluded by the filter remain `skipped`.

`RunAll` and the CLI validate the inputs of every matching profile before
observation. An invalid kubeconfig or context, missing or invalid namespace
name, negative expected count, invalid shared option, overlapping profile
outputs or filter that matches no checks leaves existing files untouched.
Before observation, the CLI creates the output directory if needed and
checks that it can create and remove a temporary file. It checks for path
conflicts such as a directory named `report.yaml` before observation and
again before writing. If the deadline expires during these initial output
checks, the CLI leaves earlier reports untouched.
Each file is replaced atomically. If the report itself
is a symlink, the write replaces the link and leaves its target alone.
If a file fails to render or write, the CLI reports the error and still
tries the remaining formats and profiles. Check for errors before using
the files together. An earlier report may remain at the failed path.
An excluded profile needs no namespace.
Only the availability and namespace scope checks request API resource
discovery. Only the reference resolution check lists ClusterProfiles
referenced by PlacementDecisions.

For an independent `flag.FlagSet`, `RegisterFlags` binds both profiles.
Define any custom scheduler flags first so the suite can reuse them.
To share a single `--kubeconfig` path with controller-runtime, call its
`config.RegisterFlags(fs)` before
`conformance.RegisterFlags(fs, &o)` so both clients receive the parsed path.
When the flag is omitted, a non-empty `Options.Kubeconfig` takes precedence
over the existing flag default for the suite. Either path takes precedence
over `KUBECONFIG` when the suite loads a kubeconfig. With a REST config
or both clients, the suite ignores an inherited flag default. Passing
that same path explicitly still produces a conflict.
When reusing `Options` with another `FlagSet`, inherited defaults for the
kubeconfig, decision namespace and scheduler come from the new set.
Previously parsed values remain in `Options`. For example, an explicit
`--scheduler-name=` still selects all schedulers when the next set has a
non-empty default. Use fresh options for independent invocations.
Register before parsing so the suite receives the value
even when a callback owns the flag. A custom `--kubeconfig` value must
return a single path as a string from `Get()` or, if unavailable,
from `String()`. The suite wraps shared Go flags to capture arguments.
It forwards `Set`, `Get` and pflag `Type` when available. Keep a reference
to a custom value if you need its concrete type after registration.
Handle parsing errors before running the suite.

For example, `--mode --context=missing` fails during parsing so the
command cannot silently use the default context. Both `flag` and `pflag`
pass only the value to `RegisterFlags` callbacks. The suite rejects
values beginning with `--`, help flags and registered single-dash flags
even with `=`. To use one literally,
set the field directly, for example `options.Implementation.Mode = "--help"`.
The command must check leftover positional arguments and validate its own
unrelated flags and pflag shorthands. A Go flag set cannot see flags
registered only on the pflag set.

Registering after parsing can lose the distinction between an omitted flag
and an explicit default, especially with pflag. In that case the suite
rejects a blank or unreadable shared kubeconfig even if omitted, or a default that could
override a different path or selector in `Options`. This also applies with
injected clients. To reuse a path saved by an earlier callback, set
`Options.Kubeconfig` after registration and let the suite build the clients.
For a REST config or injected clients, register before parsing or pass
fresh `Options` directly without registering flags on the parsed set.

For a standalone command using pflag, register the suite on an independent
Go flag set as below. Call `AddGoFlagSet(fs)` after registration and before
parsing. Use a destination without overlapping flag names and leave
`flag.CommandLine` separate. pflag keeps the first binding for each name.
A stale binding can leave the suite using the default cluster or an empty
scheduler filter. Individual `AddGoFlag` calls do not mark the Go flag set as
parsed. Late registration cannot detect a callback or an explicit default
in that case. Pass the populated options to `Run` or `RunAll`.

```go
var options conformance.Options
fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
conformance.RegisterFlags(fs, &options)
flags := pflag.NewFlagSet("scheduler", pflag.ContinueOnError)
flags.AddGoFlagSet(fs)
```

### Interpreting Results

Each check records one outcome:

| Outcome | Meaning |
| --- | --- |
| `passed` | The check verified its requirement, including satisfied conditional requirements |
| `failed` | The observed output violates the requirement or recommendation |
| `skipped` | The check was excluded or information needed to verify it is missing |
| `unknown` | An environment or access error prevented verification |
| `not-supported` | An Optional capability is not provided |

Required checks always affect the profile result. Optional checks affect it only
when their feature is claimed. Unclaimed SHOULD deviations remain visible, and
MAY or Informative capabilities can be omitted. Informative denotes an opt-in
capability rather than an additional normative requirement in the KEP.

| Overall result | Meaning |
| --- | --- |
| `success` | All Required checks and checks for claimed features passed |
| `partial` | At least one of those checks was skipped, without a failure or unknown result |
| `unknown` | At least one of those checks could not be determined, or a run error occurred, without a failure |
| `failure` | A Required check found a violation, or a claimed feature did not meet its requirement |

Precedence is `failure`, `unknown`, `partial`, then `success`. Inspect the
report's result and claimed features when determining conformance.
With valid inputs, the runner writes the report even when
a check fails or verification is incomplete. It exits unsuccessfully for any
result other than `success`.

For access or discovery errors, check the kubeconfig and permissions before
rerunning. If no selected profiles exist, verify registration, inventory
selection, and readiness in the implementation. When uniqueness is skipped,
inspect the profiles identified in its reason for missing member IDs.

### Compiling Conformance tests

A test binary can run on a machine that has access to the inventory cluster
without requiring Go on that machine. From the repository root, build it with:

```sh
CONFORMANCE_BIN_DIR=$(mktemp -d)
(cd conformance && go test -c -o "$CONFORMANCE_BIN_DIR/conformance.test" .)
```

Copy the binary to the test environment if needed. To build for a different
platform, set `GOOS` and `GOARCH` on the `go test -c` command. For example,
`GOOS=linux GOARCH=amd64` builds for Linux on AMD64.

On the execution machine, set `CONFORMANCE_BIN_DIR` to the directory containing
the binary if it differs from the build output directory. Execute it with Go
test flags followed by observer options:

```sh
"$CONFORMANCE_BIN_DIR/conformance.test" -test.run='^TestConformance$' -test.v \
    --kubeconfig /absolute/path/hub.kubeconfig \
    --context inventory-hub \
    --namespace fleet-system \
    --cluster-manager fleet-manager \
    --expected-clusters 2 \
    --supported-features ClusterManagerLabel,InventoryMemberID,InventoryMemberUniqueness \
    --report-format html,yaml \
    --report-dir "$CONFORMANCE_BIN_DIR"
```

Pass observer flags directly to the binary, without the `-args` separator used
by `go test`. Each binary execution observes the cluster again. Use the suite
revision from which the binary was built when supplying submission metadata.

### Conformance Profiles

A conformance profile groups the Required checks for an API and its Optional
capabilities. This suite provides `CLUSTERPROFILE-PRODUCER` for `ClusterProfile`,
which is selected by default, and `PLACEMENTDECISION-PRODUCER` for
`PlacementDecision`. Select them with `--apis` or `--profiles`, and use
`--supported-features` to claim the capabilities of the implementation under
test. Profile selection does not replace the inventory and registration
prerequisites in [Running Tests](#running-tests).

## Conformance Reports

HTML and YAML are rendered from the same report. Each report covers one profile.
Single reports are named `report.html` and `report.yaml`; per-API output uses the
API name, such as `report-clusterprofile.yaml` and `report-placementdecision.yaml`.

YAML uses `conformance.multicluster.x-k8s.io/v1alpha1`, kind `ConformanceReport`.
This is a report schema, not a CRD to install; the tested API remains
`multicluster.x-k8s.io/v1alpha2`.

| Metadata | Interpretation |
| --- | --- |
| Implementation | Organization, project, version, source commit, source state, operating mode, URL, contacts, and reproduction reference |
| Suite | Version or source snapshot, source commit, source state, and requirement catalog digest |
| Specification | Fixed normative source revision and URL |
| API | Group version and API types revision used by the suite, not an inferred installed CRD release |
| Environment | Observed Kubernetes version, the profile's inputs (inventory, manager selection, and expected count, or decision namespace and scheduler), and object UID/resourceVersion |
| Profiles | Claimed features, every catalog check, counts, and computed results |

Development reports can omit source metadata and contain filtered results. They
cannot be submitted as conformance results. To generate a submission report,
validate it, and open a results pull request, follow
[Conformance Reports](reports/README.md). That guide also defines the report
layout, reproduction requirements, and matrix generation commands.

## Contributing to Conformance

ClusterProfile requirements and features are defined in [catalog.go](catalog.go),
with observation logic in [checks.go](checks.go). PlacementDecision requirements,
features, and checks are in [placementdecision.go](placementdecision.go).
Each requirement records its specification reference, level, and scope. Add
checks for requirements supported by the referenced specification and keep
implementation-specific setup in the implementation's test suite.

When changing a check, cover conforming and non-conforming observations, missing
prerequisites, and access errors in [suite_test.go](suite_test.go) for ClusterProfile
or [placementdecision_test.go](placementdecision_test.go) for PlacementDecision. Changes to
report acceptance or matrix generation belong in [report_test.go](report_test.go).
Keep the observer read-only and preserve the distinction between a failed check
and an environment that prevents verification.

From `conformance/`, run the module's unit tests:

```sh
go test -race -count=1 -run '^TestUnit' ./...
```

### Testing the Suite

From the repository root, `make test-conformance-envtest` exercises the observer
against a temporary control plane. `make test-conformance-kind` exercises it
against the dedicated `cluster-inventory-conformance` kind cluster; use
`make kind-conformance-down` to delete that cluster.

Both targets use `hack/conformance-seed` to create sample output. They test the
suite and CRDs, not a cluster manager's conformance. The existing CI job also runs
the module's unit tests and lint. Implementation conformance runs use the
implementation-managed inventory described in [Running Tests](#running-tests).
