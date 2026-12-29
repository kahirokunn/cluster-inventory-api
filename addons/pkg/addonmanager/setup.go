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

package addonmanager

import (
	"cmp"
	"context"
	"errors"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"
)

// Defaults for the controllers of this package.
const (
	// defaultReconciliationTimeout bounds one reconcile, including all
	// requests to the target.
	defaultReconciliationTimeout = 90 * time.Second
	// defaultBaseRetryDelay and defaultMaxRetryDelay bound the backoff after
	// a failed reconcile. A target that recovers from a prolonged outage is
	// retried within the maximum delay.
	defaultBaseRetryDelay = time.Second
	defaultMaxRetryDelay  = time.Minute
)

// ValidateManagerName checks that name can serve as the name of an AddOn
// manager. It applies the rule of AddOnClass.spec.manager.name, a domain name
// with at least one dot that fits a label value, because no class can select
// a manager with any other name. The name is also stored as a label value on
// the AddOns of the manager and prefixes its finalizers.
func ValidateManagerName(name string) error {
	if len(validation.IsDNS1123Subdomain(name)) != 0 || !strings.Contains(name, ".") ||
		len(name) > content.LabelValueMaxLength {
		return errors.New("manager name must be a domain name with at least one dot and at most 63 characters")
	}
	return nil
}

// Intervals controls how often a target is polled and how long a manager
// waits for a target connection. Changes on a target raise no event on the
// inventory cluster. Zero values select the defaults.
type Intervals struct {
	// Progress applies while an installation is changing or its target is
	// being connected. The default is 5 seconds.
	Progress time.Duration
	// Steady applies to an installation that needs no change, and to an
	// AddOn that waits for a change on the inventory cluster. The default
	// is 30 seconds.
	Steady time.Duration
	// Blocked applies while progress needs a change on the target that this
	// manager cannot make, such as resolving an ownership conflict. The
	// default is 15 seconds.
	Blocked time.Duration
	// ConnectGrace is how long the last reported state of an installation is
	// kept while the provider has not engaged its target yet. That is the
	// normal state right after the manager starts. The default is 1 minute.
	ConnectGrace time.Duration
}

func (i Intervals) withDefaults() Intervals {
	i.Progress = cmp.Or(i.Progress, 5*time.Second)
	i.Steady = cmp.Or(i.Steady, 30*time.Second)
	i.Blocked = cmp.Or(i.Blocked, 15*time.Second)
	i.ConnectGrace = cmp.Or(i.ConnectGrace, time.Minute)
	return i
}

// withControllerDefaults fills the options that the caller left unset. Each
// controller gets its own rate limiter, because a limiter tracks failures per
// request and the controllers reconcile different kinds.
func withControllerDefaults(opts controller.Options) controller.Options {
	opts.ReconciliationTimeout = cmp.Or(opts.ReconciliationTimeout, defaultReconciliationTimeout)
	if opts.RateLimiter == nil {
		opts.RateLimiter = workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](
			defaultBaseRetryDelay, defaultMaxRetryDelay)
	}
	return opts
}

// Options configures the controllers that serve one AddOn manager.
type Options struct {
	// ManagerName is the AddOnClass.spec.manager.name served by this manager.
	ManagerName string
	// Driver installs one kind of AddOn.
	Driver Driver
	// Providers derives the connection settings that a ClusterProfile
	// requests. Pass the same access configuration as to the provider.
	Providers ConfigBuilder
	// Controller configures the AddOn controller, for example its
	// concurrency. Unset fields select the defaults of this package.
	Controller controller.Options
	// Intervals controls how often targets are polled.
	Intervals Intervals
}

// SetupWithManager registers the field indexes and both controllers of one
// AddOn manager. The controllers run on the local manager, which watches the
// inventory cluster. The connections to the target clusters come from the
// provider of the multicluster manager. Register at most one Driver per
// manager.
func SetupWithManager(ctx context.Context, mgr mcmanager.Manager, opts Options) error {
	if mgr == nil {
		return errors.New("manager is required")
	}
	local := mgr.GetLocalManager()
	if err := SetupIndexes(ctx, local); err != nil {
		return err
	}
	if err := (&AddOnClassReconciler{
		Client:      local.GetClient(),
		APIReader:   local.GetAPIReader(),
		ManagerName: opts.ManagerName,
		Driver:      opts.Driver,
	}).SetupWithManager(local, controller.Options{}); err != nil {
		return err
	}
	return (&AddOnReconciler{
		Client:      local.GetClient(),
		APIReader:   local.GetAPIReader(),
		Recorder:    local.GetEventRecorder(opts.ManagerName),
		ManagerName: opts.ManagerName,
		Driver:      opts.Driver,
		Clusters:    mgr,
		Providers:   opts.Providers,
		Intervals:   opts.Intervals,
	}).SetupWithManager(local, opts.Controller)
}
