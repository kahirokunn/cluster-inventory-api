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
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	cp "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	inventoryclient "sigs.k8s.io/cluster-inventory-api/client/clientset/versioned/typed/apis/v1alpha2"
)

const (
	OrderedDecisionSlices   = "OrderedDecisionSlices"
	WorkloadScopedDecisions = "WorkloadScopedDecisions"
	SchedulerName           = "SchedulerName"
	DecisionReason          = "DecisionReason"
	DeterministicSliceNames = "DeterministicSliceNames"
)

const placementDecisionKEP = "keps/sig-multicluster/5313-placement-decision-api/README.md"

// decisionRevisionLabel is named once in KEP-5313 (Consumer Discovery), where consumers
// SHOULD group slices by a shared value during a reschedule. The KEP does not define its
// format or ask producers to set it, and the API types omit it. Slices with equal values
// are treated as one revision, using whatever the scheduler published.
const decisionRevisionLabel = "multicluster.x-k8s.io/decision-revision"

func placementDecisionRef(anchor string) string {
	return kepRef(PlacementDecisionSpecRevision, placementDecisionKEP, anchor)
}

// placementDecisionCatalog lists what a PlacementDecision producer is checked against.
var placementDecisionCatalog = []Requirement{
	{
		ID:          CheckPlacementDecisionAPIAvailability,
		Description: "PlacementDecision is served in multicluster.x-k8s.io/v1alpha2",
		Level:       LevelMust,
		Scope:       ScopeAPI,
		Ref:         placementDecisionRef("api-specification"),
	},
	{
		ID:          CheckPlacementDecisionNamespaced,
		Description: "PlacementDecision is namespace scoped",
		Level:       LevelMust,
		Scope:       ScopeAPI,
		Ref:         placementDecisionRef("api-specification"),
	},
	{
		ID:          CheckReferenceResolution,
		Description: "Every clusterProfileRef names an existing ClusterProfile",
		Level:       LevelMust,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("relationship-to-other-sig-multicluster-sig-mc-apis"),
	},
	{
		ID:          CheckReferenceUniqueness,
		Description: "Each decision revision lists each ClusterProfile at most once across all its slices",
		Level:       LevelMust,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("summary"),
	},
	{
		ID:          CheckDecisionKeyCorrelation,
		Description: "All slices of a multi-slice decision share the same non-empty decision-key",
		Level:       LevelMust,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("slicing"),
	},
	{
		ID:          CheckDecisionIndexOrdering,
		Description: "Multiple slices of one decision revision have consecutive decision-index values starting at zero",
		Level:       LevelShould,
		Feature:     OrderedDecisionSlices,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("slicing"),
	},
	{
		ID:          CheckPlacementKeyPresence,
		Description: "Each decision using placement-key carries one non-empty value on all its slices",
		Level:       LevelMay,
		Feature:     WorkloadScopedDecisions,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("slicing"),
	},
	{
		ID:          CheckSchedulerNamePresence,
		Description: "Every selected slice, including siblings in a matching revision, reports a non-blank schedulerName",
		Level:       LevelInformative,
		Feature:     SchedulerName,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("api-definition"),
	},
	{
		ID:          CheckDecisionReasonPresence,
		Description: "Every selected decision entry reports a non-blank reason",
		Level:       LevelInformative,
		Feature:     DecisionReason,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("lifecycle"),
	},
	{
		ID:          CheckSliceNameMatchesIndex,
		Description: "Each decision has a unique name base and distinct numeric suffixes matching decision-index when set",
		Level:       LevelInformative,
		Feature:     DeterministicSliceNames,
		Scope:       ScopeDecision,
		Ref:         placementDecisionRef("consumer-discovery-and-usage"),
	},
}

var placementDecisionResource = servedResource{
	name:              cp.PlacementDecisionSchemeGroupVersionResource.Resource,
	listing:           "placement decisions",
	availabilityCheck: CheckPlacementDecisionAPIAvailability,
	namespacedCheck:   CheckPlacementDecisionNamespaced,
}

var errMissingDecisionNamespace = errors.New("environment.decisionNamespace is required")

var placementDecisionProducer = profile{
	name:     PlacementDecisionProducerProfile,
	api:      PlacementDecisionAPI,
	spec:     Specification{Revision: PlacementDecisionSpecRevision, URL: placementDecisionRef("")},
	catalog:  placementDecisionCatalog,
	features: featuresOf(placementDecisionCatalog),
	digest:   digestOf(placementDecisionCatalog),
	environment: func(o Options) Environment {
		return Environment{
			DecisionNamespace: o.DecisionNamespace,
			SchedulerName:     o.SchedulerName,
			ObservedDecisions: []ObservedDecision{},
		}
	},
	validateEnvironment: func(e Environment) error {
		if e.InventoryNamespace != "" || e.ClusterManager != "" || e.ExpectedClusters != 0 || len(e.ObservedProfiles) != 0 {
			return errors.New("PlacementDecision report contains ClusterProfile environment data")
		}
		if e.SchedulerName != "" && strings.TrimSpace(e.SchedulerName) == "" {
			return errors.New("scheduler-name cannot contain only whitespace")
		}
		if strings.TrimSpace(e.DecisionNamespace) == "" {
			return errMissingDecisionNamespace
		}
		return validateNamespaceName(e.DecisionNamespace)
	},
	observed: func(e Environment) (string, string, []ObjectReference) {
		refs := make([]ObjectReference, 0, len(e.ObservedDecisions)+len(e.RelatedDecisions))
		for _, group := range [][]ObservedDecision{e.ObservedDecisions, e.RelatedDecisions} {
			for _, d := range group {
				refs = append(refs, d.ObjectReference)
			}
		}
		return "decision", e.DecisionNamespace, refs
	},
	namespaceColumn: "Decision namespace",
	observe:         observePlacementDecisions,
}

// A decision group contains one key and revision, or a single unkeyed slice.
type decisionGroup struct {
	key      string // common decision-key, empty when absent
	revision string
	slices   []cp.PlacementDecision
}

func (g decisionGroup) name() string {
	if g.key == "" {
		return sliceName(g.slices[0])
	}
	name := "decision-key " + strconv.Quote(g.key)
	if g.revision != "" {
		name += " revision " + strconv.Quote(g.revision)
	}
	return name
}

type decisionSnapshot struct {
	discovered
	// decisions are the selected decision revisions' slices, sorted by name.
	decisions     []cp.PlacementDecision
	schedulerName string
	groups        []decisionGroup
	// Unattributed slices have no scheduler match or named sibling.
	// Only keyed slices can explain earlier indexes.
	unattributed []cp.PlacementDecision
	indexesByKey map[string]decisionIndexes
	// A consumer grouping by name can see the same base outside the selected decisions.
	namespaceDecisions []cp.PlacementDecision
	listError          error
	// profiles are the ClusterProfiles in every namespace a reference points to.
	profiles      map[types.NamespacedName]bool
	profileErrors map[string]error
	// Namespaces not attempted after the shared context ended.
	unlisted map[string]bool
}

func listPlacementDecisions(ctx context.Context, o Options) (*cp.PlacementDecisionList, error) {
	decisions, err := clientFor(ctx, func() inventoryclient.PlacementDecisionInterface {
		api := o.ClusterInventory.ApisV1alpha2()
		if invalidClient(api) {
			return nil
		}
		return api.PlacementDecisions(o.DecisionNamespace)
	})
	if err != nil {
		return nil, err
	}
	list, err := decisions.List(ctx, metav1.ListOptions{})
	if list == nil && err == nil {
		return nil, errors.New("PlacementDecision client returned a nil list")
	}
	return list, err
}

func observePlacementDecisions(
	ctx context.Context,
	o Options,
	r *ConformanceReport,
	checks map[string]bool,
) (func(Requirement) TestResult, error) {
	if err := readNamespace(ctx, o, "decision", o.DecisionNamespace); err != nil {
		return nil, err
	}
	s := decisionSnapshot{schedulerName: o.SchedulerName}
	s.discovered = discoverResource(ctx, o, checks, placementDecisionResource)
	s.listError = s.apiError
	needsList := len(checks) != 1 || !checks[CheckPlacementDecisionNamespaced]
	if s.apiError == nil && needsList {
		var list *cp.PlacementDecisionList
		list, s.listError = listPlacementDecisions(ctx, o)
		if s.listError == nil {
			slices.SortFunc(list.Items, func(a, b cp.PlacementDecision) int { return strings.Compare(a.Name, b.Name) })
			s.selectDecisions(list.Items)
		}
	}
	interruption := observationContextError(ctx, s.listError)
	if s.listError == nil && checks[CheckReferenceResolution] {
		interruption = s.listReferencedProfiles(ctx, o)
	}
	r.Environment.ObservedDecisions = recordDecisions(s.decisions)
	r.Environment.RelatedDecisions = recordDecisions(s.relatedDecisions())
	return func(req Requirement) TestResult { return checkDecisions(req, s) }, interruption
}

var recordedDecisionLabels = []string{
	cp.DecisionKeyLabel, decisionRevisionLabel, cp.DecisionIndexLabel, cp.PlacementKeyLabel,
}

func recordDecisions(decisions []cp.PlacementDecision) []ObservedDecision {
	records := make([]ObservedDecision, 0, len(decisions))
	for _, d := range decisions {
		scheduler := d.SchedulerName
		observed := ObservedDecision{
			ObjectReference: referenceTo(d.ObjectMeta),
			SchedulerName:   &scheduler,
			Labels:          DecisionLabels{},
		}
		for _, key := range recordedDecisionLabels {
			if value, ok := d.Labels[key]; ok {
				observed.Labels[key] = &value
			}
		}
		records = append(records, observed)
	}
	return records
}

// Retain the metadata that can affect checks across the scheduler filter.
// Include all revisions of a selected key: a named sibling can attribute an
// otherwise unnamed index to a different scheduler.
func (s decisionSnapshot) relatedDecisions() []cp.PlacementDecision {
	if len(s.decisions) == len(s.namespaceDecisions) {
		return nil
	}
	selected, keys := map[string]bool{}, map[string]bool{}
	bases := map[sliceGroupID]bool{}
	for _, d := range s.decisions {
		selected[d.Name] = true
		if key := d.Labels[cp.DecisionKeyLabel]; key != "" {
			keys[key] = true
		}
		if base, index := splitSliceName(d.Name); index != "" {
			bases[sliceGroupID{base, d.Labels[decisionRevisionLabel]}] = true
		}
	}
	var related []cp.PlacementDecision
	for _, d := range s.namespaceDecisions {
		if selected[d.Name] {
			continue
		}
		key := d.Labels[cp.DecisionKeyLabel]
		base, suffix := splitSliceName(d.Name)
		sameBase := suffix != "" && bases[sliceGroupID{base, d.Labels[decisionRevisionLabel]}]
		index := decimalIndex(d.Labels[cp.DecisionIndexLabel])
		unkeyed := key == "" && strings.TrimSpace(d.SchedulerName) == "" && index != "" && index != "0"
		if keys[key] || sameBase || unkeyed {
			related = append(related, d)
		}
	}
	return related
}

func (s *decisionSnapshot) selectDecisions(decisions []cp.PlacementDecision) {
	s.namespaceDecisions = decisions
	s.decisions, s.unattributed = selectSchedulerSlices(decisions, s.schedulerName)
	s.indexesByKey = s.observedIndexesByKey()
	s.groups = groupDecisions(s.decisions)
}

// A group is identified by a decision key or name base within a namespace and revision.
type sliceGroupID struct{ value, revision string }

// schedulerName is optional on each slice. Once a slice matches, observe its
// whole revision so the filter cannot hide a duplicate or create an index gap.
func selectSchedulerSlices(
	decisions []cp.PlacementDecision, scheduler string,
) (selected, unattributed []cp.PlacementDecision) {
	if scheduler == "" {
		return decisions, nil
	}
	// An entry means this revision names at least one scheduler. Any match
	// selects the revision, regardless of the order of its slices.
	matches := map[sliceGroupID]bool{}
	for _, d := range decisions {
		key := d.Labels[cp.DecisionKeyLabel]
		if key != "" && strings.TrimSpace(d.SchedulerName) != "" {
			id := sliceGroupID{key, d.Labels[decisionRevisionLabel]}
			matches[id] = matches[id] || d.SchedulerName == scheduler
		}
	}
	for _, d := range decisions {
		id := sliceGroupID{d.Labels[cp.DecisionKeyLabel], d.Labels[decisionRevisionLabel]}
		match, named := matches[id]
		if d.SchedulerName == scheduler || match {
			selected = append(selected, d)
		} else if !named && strings.TrimSpace(d.SchedulerName) == "" {
			unattributed = append(unattributed, d)
		}
	}
	return selected, unattributed
}

func groupDecisions(decisions []cp.PlacementDecision) []decisionGroup {
	var groups []decisionGroup
	byKey := map[sliceGroupID]int{}
	for _, d := range decisions {
		key, revision := d.Labels[cp.DecisionKeyLabel], d.Labels[decisionRevisionLabel]
		id := sliceGroupID{key, revision}
		i, found := byKey[id]
		if !found {
			i = len(groups)
			groups = append(groups, decisionGroup{key: key, revision: revision})
			if key != "" {
				byKey[id] = i
			}
		}
		groups[i].slices = append(groups[i].slices, d)
	}
	return groups
}

// listReferencedProfiles lists ClusterProfiles once per referenced namespace,
// which may lie outside the decision namespace.
func (s *decisionSnapshot) listReferencedProfiles(ctx context.Context, o Options) error {
	var interruptions []error
	namespaces := []string{}
	for _, d := range s.decisions {
		for _, e := range d.Decisions {
			if ref := profileRef(d, e); validProfileRef(ref) {
				namespaces = append(namespaces, ref.Namespace)
			}
		}
	}
	slices.Sort(namespaces)
	s.profiles = map[types.NamespacedName]bool{}
	s.profileErrors = map[string]error{}
	s.unlisted = map[string]bool{}
	for _, namespace := range slices.Compact(namespaces) {
		// An injected client may use a shorter deadline for a single list.
		// Only the shared context can stop lookups in other namespaces.
		if ctx.Err() != nil {
			s.unlisted[namespace] = true
			continue
		}
		list, err := listClusterProfiles(ctx, o, namespace)
		if err != nil {
			s.profileErrors[namespace] = err
			// A later cancellation belongs to the request it interrupts.
			if cause := observationContextError(ctx, err); cause != nil {
				interruptions = append(interruptions,
					fmt.Errorf("list referenced ClusterProfiles in namespace %q: %w", namespace, cause))
			}
			continue
		}
		for _, p := range list.Items {
			s.profiles[types.NamespacedName{Namespace: p.Namespace, Name: p.Name}] = true
		}
	}
	if n := len(s.unlisted); n > 0 {
		cause := observationContextError(ctx, ctx.Err())
		interruptions = append(interruptions, fmt.Errorf("skipped %d reference namespaces: %w", n, cause))
	}
	return errors.Join(interruptions...)
}

// profileRef resolves a reference; an empty namespace means the decision's own.
func profileRef(d cp.PlacementDecision, e cp.ClusterDecision) types.NamespacedName {
	namespace := e.ClusterProfileRef.Namespace
	if namespace == "" {
		namespace = d.Namespace
	}
	return types.NamespacedName{Namespace: namespace, Name: e.ClusterProfileRef.Name}
}

// v1alpha1 allowed references that cannot name a Kubernetes object.
// Check the effective namespace after applying the decision's default.
func validProfileRef(ref types.NamespacedName) bool {
	return len(validation.IsDNS1123Label(ref.Namespace)) == 0 && len(validation.IsDNS1123Subdomain(ref.Name)) == 0
}

func invalidRefDescription(ref types.NamespacedName) string {
	return fmt.Sprintf("an invalid target (namespace %q, name %q)", ref.Namespace, ref.Name)
}

func sliceName(d cp.PlacementDecision) string {
	return types.NamespacedName{Namespace: d.Namespace, Name: d.Name}.String()
}

// decimalIndex removes leading zeros and returns "" for anything other than decimal digits.
func decimalIndex(value string) string {
	if value == "" {
		return ""
	}
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return ""
		}
	}
	if index := strings.TrimLeft(value, "0"); index != "" {
		return index
	}
	return "0"
}

func checkDecisions(req Requirement, s decisionSnapshot) TestResult {
	if req.ID == CheckPlacementDecisionAPIAvailability || req.ID == CheckPlacementDecisionNamespaced {
		return checkAPI(req, s.discovered, placementDecisionResource, s.listError)
	}
	if s.apiError != nil {
		return outcome(req, Unknown, "API discovery failed: "+s.apiError.Error())
	}
	if s.listError != nil {
		return outcome(req, Unknown, "Cannot list placement decisions: "+s.listError.Error())
	}
	if len(s.decisions) == 0 {
		if s.schedulerName != "" {
			message := fmt.Sprintf("No PlacementDecision to verify for schedulerName %q", s.schedulerName)
			if req.ID == CheckDecisionKeyCorrelation {
				return s.decisionKeyResult(req, Unknown, message)
			}
			if req.ID == CheckSchedulerNamePresence && len(s.unattributed) > 0 {
				message += "; " + s.excludedSchedulerMessage()
			}
			return outcome(req, Unknown, message)
		}
		return outcome(req, Unknown, "No PlacementDecision to verify; publish at least one decision before running")
	}
	switch req.ID {
	case CheckReferenceResolution:
		return checkReferences(req, s)
	case CheckReferenceUniqueness:
		return checkUniqueReferences(req, s)
	case CheckDecisionKeyCorrelation:
		return checkDecisionKeys(req, s)
	case CheckDecisionIndexOrdering:
		return s.checkIndexOrdering(req)
	case CheckPlacementKeyPresence:
		return s.checkPlacementKeys(req)
	case CheckSliceNameMatchesIndex:
		return checkSliceNames(req, s)
	case CheckSchedulerNamePresence:
		return s.checkSchedulerNames(req)
	case CheckDecisionReasonPresence:
		return s.checkDecisionReasons(req)
	}
	return outcome(req, Unknown, "No check implemented for "+req.ID)
}

func (s decisionSnapshot) sliceSource(d cp.PlacementDecision) string {
	if s.schedulerName != "" && strings.TrimSpace(d.SchedulerName) != "" && d.SchedulerName != s.schedulerName {
		return fmt.Sprintf("%s (scheduler %q)", sliceName(d), d.SchedulerName)
	}
	return sliceName(d)
}

func checkReferences(req Requirement, s decisionSnapshot) TestResult {
	var messages []string
	state := Passed
	for _, d := range s.decisions {
		var missing, unavailable []string
		for _, e := range d.Decisions {
			ref := profileRef(d, e)
			if !validProfileRef(ref) {
				missing = append(missing, invalidRefDescription(ref))
			} else if s.profileErrors[ref.Namespace] != nil {
				unavailable = append(unavailable, ref.Namespace)
			} else if !s.unlisted[ref.Namespace] && !s.profiles[ref] {
				missing = append(missing, ref.String())
			}
		}
		if len(missing) == 0 && len(unavailable) == 0 {
			continue
		}
		// Attribute the failed lookups once per slice and report each
		// namespace's API error once below, even for shared references.
		message := s.sliceSource(d)
		if len(missing) > 0 {
			slices.Sort(missing)
			message = "No such ClusterProfile: " + message + " references " + strings.Join(slices.Compact(missing), ", ")
			state = Failed
		}
		if len(unavailable) > 0 {
			slices.Sort(unavailable)
			message += " (unverified references in " + strings.Join(slices.Compact(unavailable), ", ") + ")"
		}
		messages = append(messages, message)
	}
	if len(s.profileErrors) > 0 {
		reasons := make([]string, 0, len(s.profileErrors))
		for _, namespace := range slices.Sorted(maps.Keys(s.profileErrors)) {
			reasons = append(reasons, namespace+": "+s.profileErrors[namespace].Error())
		}
		messages = append(messages, "Cannot list ClusterProfiles in "+strings.Join(reasons, "; "))
		if state != Failed {
			state = Unknown
		}
	}
	if n := len(s.unlisted); n > 0 {
		messages = append(messages, fmt.Sprintf("Skipped %d reference namespaces after interruption", n))
		if state != Failed {
			state = Unknown
		}
	}
	return outcome(req, state, strings.Join(messages, "; "))
}

func checkUniqueReferences(req Requirement, s decisionSnapshot) TestResult {
	duplicates := []string{}
	for _, g := range s.groups {
		// Store the first index for each target. Only duplicates need
		// source lists, and publisher names appear once per affected slice.
		first := map[types.NamespacedName]int{}
		repeated := map[string][]string{}
		var publishers []string
		involved := map[int]bool{}
		for i, d := range g.slices {
			for _, e := range d.Decisions {
				ref := profileRef(d, e)
				prev, seen := first[ref]
				if !seen {
					first[ref] = i
					continue
				}
				involved[prev], involved[i] = true, true
				target := ref.String()
				if !validProfileRef(ref) {
					target = invalidRefDescription(ref)
				}
				if repeated[target] == nil {
					repeated[target] = []string{sliceName(g.slices[prev])}
				}
				repeated[target] = append(repeated[target], sliceName(d))
			}
		}
		for _, target := range slices.Sorted(maps.Keys(repeated)) {
			sources := strings.Join(slices.Compact(repeated[target]), ", ")
			duplicates = append(duplicates, fmt.Sprintf("%s lists %s more than once (%s)", g.name(), target, sources))
		}
		for _, i := range slices.Sorted(maps.Keys(involved)) {
			d := g.slices[i]
			if source := s.sliceSource(d); source != sliceName(d) {
				publishers = append(publishers, source)
			}
		}
		if len(publishers) != 0 {
			duplicates = append(duplicates, "Other publishers: "+strings.Join(publishers, ", "))
		}
	}
	if len(duplicates) > 0 {
		return outcome(req, Failed, strings.Join(duplicates, "; "))
	}
	return outcome(req, Passed, "")
}

func checkDecisionKeys(req Requirement, s decisionSnapshot) TestResult {
	var violations []string
	gaps := map[string]bool{}
	for _, d := range s.decisions {
		index := decimalIndex(d.Labels[cp.DecisionIndexLabel])
		if index == "" || index == "0" {
			continue
		}
		key := d.Labels[cp.DecisionKeyLabel]
		if key == "" {
			violations = append(violations, fmt.Sprintf("%s: decision-index %s has no decision-key", sliceName(d), index))
		} else if !indexInPrefix(index, s.indexesByKey[key].prefix) {
			gaps[key] = true
		}
	}
	state := Passed
	if len(violations) > 0 {
		state = Failed
	} else if len(gaps) > 0 {
		state = Skipped
	}
	messages := violations
	for _, key := range slices.Sorted(maps.Keys(gaps)) {
		messages = append(messages, fmt.Sprintf("Cannot verify index %d for decision-key %q",
			s.indexesByKey[key].prefix, key))
	}
	return s.decisionKeyResult(req, state, strings.Join(messages, "; "))
}

// A positive index proves a multi-slice decision. Without a key or scheduler
// name, the slice can neither be attributed to the selection nor ruled out.
func (s decisionSnapshot) decisionKeyResult(req Requirement, state Outcome, message string) TestResult {
	if len(s.unattributed) == 0 {
		return outcome(req, state, message)
	}
	var names []string
	for _, d := range s.unattributed {
		key := d.Labels[cp.DecisionKeyLabel]
		index := decimalIndex(d.Labels[cp.DecisionIndexLabel])
		switch {
		case key == "" && index != "" && index != "0":
			names = append(names, sliceName(d)+" (index "+index+", no decision-key)")
			if state == Passed {
				state = Skipped
			}
		case indexInPrefix(index, s.indexesByKey[key].prefix):
			names = append(names, sliceName(d))
		}
	}
	if message != "" {
		message += "; "
	}
	message += s.excludedSchedulerMessage()
	if len(names) > 0 {
		message += "; indexed slices relevant to the key check: " + strings.Join(names, ", ")
	}
	return outcome(req, state, message)
}

func (s decisionSnapshot) excludedSchedulerMessage() string {
	return fmt.Sprintf("Excluded %d PlacementDecision slices with no attributable scheduler", len(s.unattributed))
}

func indexInPrefix(index string, length int) bool {
	n, err := strconv.Atoi(index)
	return err == nil && n < length
}

// Keep the observed indexes beyond the first gap. They can explain a
// different gap in a revision even when the combined sequence is incomplete.
type decisionIndexes struct {
	ordered []string
	prefix  int // length of the consecutive sequence starting at zero
}

func sortedIndexes[T any](indexes map[string]T) decisionIndexes {
	// Normalized decimal labels can exceed the range of an int.
	ordered := slices.SortedFunc(maps.Keys(indexes), func(a, b string) int {
		if len(a) != len(b) {
			return len(a) - len(b)
		}
		return strings.Compare(a, b)
	})
	prefix := 0
	for prefix < len(ordered) && ordered[prefix] == strconv.Itoa(prefix) {
		prefix++
	}
	return decisionIndexes{ordered: ordered, prefix: prefix}
}

// An entirely unnamed revision can explain an earlier index during a
// reschedule, without bringing its targets into the selection.
func (s decisionSnapshot) observedIndexesByKey() map[string]decisionIndexes {
	byKey := map[string]map[string]bool{}
	add := func(d cp.PlacementDecision) {
		key := d.Labels[cp.DecisionKeyLabel]
		index := decimalIndex(d.Labels[cp.DecisionIndexLabel])
		if key == "" || index == "" {
			return
		}
		if byKey[key] == nil {
			byKey[key] = map[string]bool{}
		}
		byKey[key][index] = true
	}
	for _, d := range s.decisions {
		add(d)
	}
	for _, d := range s.unattributed {
		if byKey[d.Labels[cp.DecisionKeyLabel]] != nil {
			add(d)
		}
	}
	observed := map[string]decisionIndexes{}
	for key, indexes := range byKey {
		observed[key] = sortedIndexes(indexes)
	}
	return observed
}

func (s decisionSnapshot) checkIndexOrdering(req Requirement) TestResult {
	var problems, incomplete []string
	observedSequence := false
	for _, g := range s.groups {
		uses, issues, gap := s.checkRevisionIndexes(g)
		if !uses {
			continue
		}
		observedSequence = observedSequence || len(g.slices) > 1
		for _, issue := range issues {
			problems = append(problems, g.name()+": "+issue)
		}
		if gap != "" {
			incomplete = append(incomplete, g.name()+": "+gap)
		}
	}
	if len(problems) > 0 {
		message := "Inconsistent when observed: " + strings.Join(problems, "; ")
		if len(incomplete) > 0 {
			message += "; Unverified: " + strings.Join(incomplete, "; ")
		}
		return outcome(req, Failed, message)
	}
	if len(incomplete) > 0 {
		return outcome(req, Skipped, strings.Join(incomplete, "; "))
	}
	if !observedSequence {
		return outcome(req, Skipped, "No multi-slice decision revision uses decision-index")
	}
	return outcome(req, Passed, "")
}

// checkRevisionIndexes distinguishes an observed violation from a gap accounted for by another revision.
func (s decisionSnapshot) checkRevisionIndexes(g decisionGroup) (uses bool, problems []string, incomplete string) {
	byIndex := map[string][]string{}
	for _, d := range g.slices {
		value, present := d.Labels[cp.DecisionIndexLabel]
		uses = uses || present
		index := decimalIndex(value)
		switch {
		case !present:
			problems = append(problems, s.sliceSource(d)+" has no decision-index")
		case index == "":
			problems = append(problems, fmt.Sprintf("%s has decision-index %q, not a non-negative integer",
				s.sliceSource(d), value))
		default:
			byIndex[index] = append(byIndex[index], s.sliceSource(d))
		}
	}
	revision := sortedIndexes(byIndex)
	for _, index := range revision.ordered {
		if names := byIndex[index]; len(names) > 1 {
			problems = append(problems, fmt.Sprintf("decision-index %s is on %s", index, strings.Join(names, ", ")))
		}
	}
	if revision.prefix == len(byIndex) {
		return uses, problems, ""
	}
	if g.key == "" {
		return uses, append(problems, "cannot identify earlier slices without a decision-key"), ""
	}
	observed := s.indexesByKey[g.key]
	// The combined list contains every index in this revision. At the
	// first difference its smaller index belongs only to another revision.
	for i, index := range revision.ordered {
		if observed.ordered[i] != index {
			incomplete = fmt.Sprintf("index %s is visible only in another revision", observed.ordered[i])
			break
		}
	}
	last := revision.ordered[len(revision.ordered)-1]
	if !indexInPrefix(last, observed.prefix) {
		if observed.prefix == 0 {
			problems = append(problems, "slice 0 is missing from the observed decision")
		} else {
			problems = append(problems, fmt.Sprintf("decision-index %d is missing", observed.prefix))
		}
	}
	return uses, problems, incomplete
}

func (s decisionSnapshot) checkPlacementKeys(req Requirement) TestResult {
	missing, mixed := []string{}, []string{}
	observed := false
	for _, g := range s.groups {
		if !slices.ContainsFunc(g.slices, func(d cp.PlacementDecision) bool {
			_, present := d.Labels[cp.PlacementKeyLabel]
			return present
		}) {
			continue
		}
		observed = true
		values := map[string]bool{}
		var sources []string
		for _, d := range g.slices {
			if key := d.Labels[cp.PlacementKeyLabel]; key != "" {
				values[key] = true
				sources = append(sources, fmt.Sprintf("%s=%q", s.sliceSource(d), key))
			} else {
				missing = append(missing, s.sliceSource(d))
			}
		}
		if len(values) > 1 {
			mixed = append(mixed, fmt.Sprintf("%s has placement-key values %s (%s)",
				g.name(), strings.Join(slices.Sorted(maps.Keys(values)), ", "), strings.Join(sources, ", ")))
		}
	}
	if len(mixed) > 0 {
		if len(missing) > 0 {
			mixed = append(mixed, "Missing placement-key on: "+strings.Join(missing, ", "))
		}
		return outcome(req, Failed, strings.Join(mixed, "; "))
	}
	if !observed {
		return outcome(req, NotSupported, "No decision uses placement-key")
	}
	return unmet(req, "Not reported on: ", missing)
}

func checkSliceNames(req Requirement, s decisionSnapshot) TestResult {
	var mismatched, unverified []string
	checkedAny := false
	bases := map[sliceGroupID][]cp.PlacementDecision{}
	for _, g := range s.groups {
		var base string
		var names []string
		differentBases := false
		for _, d := range g.slices {
			prefix, suffix := splitSliceName(d.Name)
			label, labeled := d.Labels[cp.DecisionIndexLabel]
			if len(g.slices) == 1 && !labeled && suffix == "" {
				continue // a decision of one slice has no slice number to carry in its name
			}
			checkedAny = true
			if suffix == "" || labeled && suffix != decimalIndex(label) {
				name := s.sliceSource(d)
				if labeled {
					name += " (decision-index " + label + ")"
				}
				mismatched = append(mismatched, name)
			}
			if suffix == "" {
				continue
			}
			bases[sliceGroupID{prefix, g.revision}] = nil
			if base == "" {
				base = prefix
			}
			names = append(names, s.sliceSource(d))
			differentBases = differentBases || prefix != base
		}
		if differentBases {
			mismatched = append(mismatched, strings.Join(names, ", ")+" use different name bases")
		}
	}

	// A consumer sees all names sharing a selected base and revision.
	// For example, job-0 and job-00 collide even if one has no key.
	namesByIndex := map[sliceGroupID][]string{}
	for _, d := range s.namespaceDecisions {
		prefix, suffix := splitSliceName(d.Name)
		if suffix == "" {
			continue
		}
		id := sliceGroupID{prefix, d.Labels[decisionRevisionLabel]}
		if _, selected := bases[id]; !selected {
			continue
		}
		bases[id] = append(bases[id], d)
		position := sliceGroupID{prefix + "-" + suffix, id.revision}
		namesByIndex[position] = append(namesByIndex[position], s.sliceSource(d))
	}
	for position, names := range namesByIndex {
		if len(names) < 2 {
			continue
		}
		_, index := splitSliceName(position.value)
		mismatched = append(mismatched, fmt.Sprintf("%s name index %s", strings.Join(names, ", "), index))
	}
	for id, siblings := range bases {
		if len(siblings) < 2 {
			continue
		}
		if conflict := s.nameBaseConflict(siblings, id.value); conflict != "" {
			mismatched = append(mismatched, conflict)
		}
		for _, d := range siblings {
			if d.Labels[cp.DecisionKeyLabel] == "" {
				unverified = append(unverified, s.sliceSource(d))
			}
		}
	}
	var missingKeys string
	if len(unverified) > 0 {
		slices.Sort(unverified)
		missingKeys = "Missing decision-key on slices sharing a name base: " + strings.Join(unverified, ", ")
	}
	if len(mismatched) > 0 {
		result := unmet(req, "Inconsistent slice name: ", mismatched)
		if missingKeys != "" {
			result.Message += "; " + missingKeys
		}
		return result
	}
	if missingKeys != "" {
		return outcome(req, Skipped, missingKeys)
	}
	if !checkedAny {
		return outcome(req, Skipped, "Only unindexed single-slice decisions with plain names were observed")
	}
	return outcome(req, Passed, "")
}

// Without a common decision-key, distinct workload labels can still prove
// that a consumer grouping by name would combine different decisions.
func (s decisionSnapshot) nameBaseConflict(siblings []cp.PlacementDecision, base string) string {
	for _, label := range []string{cp.DecisionKeyLabel, cp.PlacementKeyLabel} {
		byValue := map[string][]string{}
		unkeyed := false
		for _, d := range siblings {
			if value := d.Labels[label]; value != "" {
				byValue[value] = append(byValue[value], s.sliceSource(d))
				unkeyed = unkeyed || d.Labels[cp.DecisionKeyLabel] == ""
			}
		}
		// A placement mismatch confined to a single decision-key belongs
		// to the placement check, even if another slice lacks both labels.
		if len(byValue) < 2 || label == cp.PlacementKeyLabel && !unkeyed {
			continue
		}
		details := make([]string, 0, len(byValue))
		for _, value := range slices.Sorted(maps.Keys(byValue)) {
			details = append(details, fmt.Sprintf("%q (%s)", value, strings.Join(byValue[value], ", ")))
		}
		return fmt.Sprintf("base %q is shared by different %s values: %s", base, label, strings.Join(details, ", "))
	}
	return ""
}

// splitSliceName returns the base and decimal index in <base>-<slice-index>.
func splitSliceName(name string) (base, index string) {
	cut := strings.LastIndexByte(name, '-')
	if cut <= 0 {
		return "", ""
	}
	return name[:cut], decimalIndex(name[cut+1:])
}

func (s decisionSnapshot) checkSchedulerNames(req Requirement) TestResult {
	var missing, others []string
	for _, d := range s.decisions {
		if strings.TrimSpace(d.SchedulerName) == "" {
			missing = append(missing, sliceName(d))
		} else if s.schedulerName != "" && d.SchedulerName != s.schedulerName {
			others = append(others, fmt.Sprintf("%s (%q)", sliceName(d), d.SchedulerName))
		}
	}
	result := unmet(req, "Not reported on: ", missing)
	var notes []string
	if result.Message != "" {
		notes = append(notes, result.Message)
	}
	if len(others) > 0 {
		notes = append(notes, "Selected revisions also include other scheduler names: "+strings.Join(others, ", "))
	}
	if len(s.unattributed) > 0 {
		notes = append(notes, s.excludedSchedulerMessage())
	}
	result.Message = strings.Join(notes, ". ")
	return result
}

func (s decisionSnapshot) checkDecisionReasons(req Requirement) TestResult {
	missing := []string{}
	entries := 0
	for _, d := range s.decisions {
		entries += len(d.Decisions)
		if slices.ContainsFunc(d.Decisions, func(e cp.ClusterDecision) bool { return strings.TrimSpace(e.Reason) == "" }) {
			missing = append(missing, s.sliceSource(d))
		}
	}
	if entries == 0 {
		return outcome(req, Skipped, "No decision entries to verify a reason")
	}
	return unmet(req, "Not reported on: ", missing)
}
