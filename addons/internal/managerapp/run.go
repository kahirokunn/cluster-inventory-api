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

// Package managerapp hosts one AddOn manager per process.
package managerapp

import (
	"context"
	"flag"
	"os"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	mcmanager "sigs.k8s.io/multicluster-runtime/pkg/manager"
	clusterinventoryapi "sigs.k8s.io/multicluster-runtime/providers/cluster-inventory-api"
	"sigs.k8s.io/multicluster-runtime/providers/cluster-inventory-api/kubeconfigstrategy"

	"sigs.k8s.io/cluster-inventory-api/addons/internal/serverflags"
	"sigs.k8s.io/cluster-inventory-api/addons/pkg/addonmanager"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
	"sigs.k8s.io/cluster-inventory-api/pkg/access"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(api.AddToScheme(scheme))
	utilruntime.Must(inventory.AddToScheme(scheme))
}

// Run parses the flags, starts a manager for the inventory cluster and serves
// the AddOnClasses that select the manager name. A command registers its own
// flags before calling Run. newDriver runs after the flags are parsed.
func Run(defaultManagerName string, newDriver func() (addonmanager.Driver, error)) {
	var (
		managerName             string
		probeAddr               string
		leaderElectionNamespace string
		enableLeaderElection    bool
		concurrency             int
		targetQPS               float64
		targetBurst             int
		targetTimeout           time.Duration
		servers                 serverflags.Options
	)
	providerFile := access.SetupProviderFileFlag()
	flag.StringVar(&managerName, "manager-name", defaultManagerName,
		"Domain name that AddOnClass.spec.manager.name selects.")
	servers.BindFlags(flag.CommandLine, "metrics server")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for the manager. "+
		"Enabling this will ensure there is only one active manager.")
	flag.StringVar(&leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace of the leader election Lease. Defaults to the namespace of the manager.")
	flag.IntVar(&concurrency, "addon-concurrency", 4, "Number of AddOns that are reconciled concurrently.")
	flag.Float64Var(&targetQPS, "target-qps", 25, "Sustained requests per second to each target cluster.")
	flag.IntVar(&targetBurst, "target-burst", 50, "Burst of requests to each target cluster.")
	flag.DurationVar(&targetTimeout, "target-timeout", 15*time.Second, "Timeout of one request to a target cluster.")
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	if err := addonmanager.ValidateManagerName(managerName); err != nil {
		setupLog.Error(err, "Invalid --manager-name", "managerName", managerName)
		os.Exit(1)
	}

	accessConfig, err := access.NewFromFile(*providerFile)
	if err != nil {
		setupLog.Error(err, "Unable to read the access provider configuration")
		os.Exit(1)
	}

	driver, err := newDriver()
	if err != nil {
		setupLog.Error(err, "Unable to create the driver")
		os.Exit(1)
	}

	// The provider keeps one connection per ClusterProfile and replaces it
	// when the access settings of the profile change.
	provider, err := clusterinventoryapi.New(clusterinventoryapi.Options{
		KubeconfigStrategyOption: kubeconfigstrategy.Option{
			AccessProvider: &kubeconfigstrategy.AccessProviderOption{Provider: accessConfig},
		},
		// Cleanup must remain possible on a cluster that reports as unhealthy.
		IsReady: func(context.Context, *inventory.ClusterProfile) bool { return true },
		NewCluster: func(_ context.Context, _ *inventory.ClusterProfile, target *rest.Config,
			opts ...cluster.Option) (cluster.Cluster, error) {
			target = rest.CopyConfig(target)
			target.QPS = float32(targetQPS)
			target.Burst = targetBurst
			target.Timeout = targetTimeout
			return cluster.New(target, opts...)
		},
		ClusterOptions: []cluster.Option{func(o *cluster.Options) {
			o.Scheme = scheme
			// Read targets directly. A cache would need list and watch
			// permissions on every kind that a driver reads.
			o.NewClient = func(target *rest.Config, opts client.Options) (client.Client, error) {
				opts.Cache = nil
				return client.New(target, opts)
			}
		}},
	})
	if err != nil {
		setupLog.Error(err, "Unable to create the cluster provider")
		os.Exit(1)
	}

	mgr, err := mcmanager.New(ctrl.GetConfigOrDie(), provider, mcmanager.Options{
		Scheme:                  scheme,
		Metrics:                 servers.MetricsOptions(),
		HealthProbeBindAddress:  probeAddr,
		LeaderElection:          enableLeaderElection,
		LeaderElectionID:        managerName,
		LeaderElectionNamespace: leaderElectionNamespace,
		// Parameters are read as unstructured objects of the driver's kind.
		Client: client.Options{Cache: &client.CacheOptions{Unstructured: true}},
	})
	if err != nil {
		setupLog.Error(err, "Unable to create the manager")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()

	if err := provider.SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Unable to set up the cluster provider")
		os.Exit(1)
	}
	if err := addonmanager.SetupWithManager(ctx, mgr, addonmanager.Options{
		ManagerName: managerName,
		Driver:      driver,
		Providers:   accessConfig,
		Controller:  controller.Options{MaxConcurrentReconciles: concurrency},
	}); err != nil {
		setupLog.Error(err, "Unable to create the controllers")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Unable to set up the health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Unable to set up the ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting the manager", "managerName", managerName)
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "Unable to run the manager")
		os.Exit(1)
	}
}
