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
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/cluster"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/multicluster-runtime/pkg/multicluster"

	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
	inventory "sigs.k8s.io/cluster-inventory-api/apis/v1alpha2"
)

// managerName is the AddOnClass.spec.manager.name that the suite serves.
const managerName = "test.example.io"

var (
	testEnv    *envtest.Environment
	k8sClient  client.Client
	driver     *fakeDriver
	stopSuite  context.CancelFunc
	settingsGK = schema.GroupVersionKind{Group: "example.io", Version: "v1", Kind: "Settings"}
)

func TestAddOnManager(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "AddOn Manager Suite")
}

// fakeDriver records the calls of the controllers and returns the state that
// a spec configured for its AddOn.
type fakeDriver struct {
	mu           sync.Mutex
	observations map[client.ObjectKey]Observation
	observeErrs  map[client.ObjectKey]error
	applyErrs    map[client.ObjectKey]error
	cleanups     map[client.ObjectKey]Cleanup
	observes     map[client.ObjectKey]int
	applies      map[client.ObjectKey]int
	deletes      map[client.ObjectKey]int
	scopes       map[client.ObjectKey]Scope
}

func newFakeDriver() *fakeDriver {
	return &fakeDriver{
		observations: map[client.ObjectKey]Observation{},
		observeErrs:  map[client.ObjectKey]error{},
		applyErrs:    map[client.ObjectKey]error{},
		cleanups:     map[client.ObjectKey]Cleanup{},
		observes:     map[client.ObjectKey]int{},
		applies:      map[client.ObjectKey]int{},
		deletes:      map[client.ObjectKey]int{},
		scopes:       map[client.ObjectKey]Scope{},
	}
}

func (d *fakeDriver) ParametersKind() schema.GroupVersionKind { return settingsGK }

func (d *fakeDriver) ValidateClass(shared *unstructured.Unstructured) error {
	return validateSettings(shared)
}

func (d *fakeDriver) ValidateAddOn(_, individual *unstructured.Unstructured) error {
	return validateSettings(individual)
}

// validateSettings rejects parameters whose spec.invalid is true.
func validateSettings(settings *unstructured.Unstructured) error {
	if settings == nil {
		return nil
	}
	if invalid, _, _ := unstructured.NestedBool(settings.Object, "spec", "invalid"); invalid {
		return errors.New("settings are marked invalid")
	}
	return nil
}

func (d *fakeDriver) Observe(_ context.Context, scope Scope) (Observation, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := client.ObjectKeyFromObject(scope.AddOn)
	d.observes[key]++
	d.scopes[key] = scope
	return d.observations[key], d.observeErrs[key]
}

func (d *fakeDriver) Apply(_ context.Context, scope Scope) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := client.ObjectKeyFromObject(scope.AddOn)
	d.applies[key]++
	d.scopes[key] = scope
	return d.applyErrs[key]
}

func (d *fakeDriver) Delete(_ context.Context, scope Scope) (Cleanup, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	key := client.ObjectKeyFromObject(scope.AddOn)
	d.deletes[key]++
	return d.cleanups[key], nil
}

func (d *fakeDriver) setObservation(key client.ObjectKey, observation Observation) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.observations[key] = observation
}

func (d *fakeDriver) setObserveError(key client.ObjectKey, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.observeErrs[key] = err
}

func (d *fakeDriver) setApplyError(key client.ObjectKey, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.applyErrs[key] = err
}

func (d *fakeDriver) setCleanup(key client.ObjectKey, cleanup Cleanup) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cleanups[key] = cleanup
}

func (d *fakeDriver) observeCount(key client.ObjectKey) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.observes[key]
}

func (d *fakeDriver) applyCount(key client.ObjectKey) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.applies[key]
}

func (d *fakeDriver) deleteCount(key client.ObjectKey) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.deletes[key]
}

func (d *fakeDriver) lastScope(key client.ObjectKey) Scope {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.scopes[key]
}

// disengagedClusters names the clusters that envtestTarget reports as not
// engaged. A spec uses it to act out a provider that has not connected a
// ClusterProfile yet, as right after the manager starts.
var disengagedClusters sync.Map

// envtestTarget serves the envtest API server as the target of every
// ClusterProfile. It stands in for the provider of a multicluster manager.
type envtestTarget struct {
	target cluster.Cluster
}

func (t envtestTarget) GetCluster(_ context.Context, name multicluster.ClusterName) (cluster.Cluster, error) {
	if _, disengaged := disengagedClusters.Load(name); disengaged {
		return nil, multicluster.ErrClusterNotFound
	}
	return t.target, nil
}

func (t envtestTarget) BuildConfigFromCP(*inventory.ClusterProfile) (*rest.Config, error) {
	return t.target.GetConfig(), nil
}

// unengaged stands in for a provider that has not engaged any cluster.
type unengaged struct{}

func (unengaged) GetCluster(context.Context, multicluster.ClusterName) (cluster.Cluster, error) {
	return nil, multicluster.ErrClusterNotFound
}

var _ = BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(GinkgoWriter), zap.UseDevMode(true)))
	SetDefaultEventuallyTimeout(15 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)
	SetDefaultConsistentlyDuration(time.Second)
	SetDefaultConsistentlyPollingInterval(50 * time.Millisecond)

	testEnv = &envtest.Environment{
		ErrorIfCRDPathMissing: true,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "..", "config", "crd", "bases")},
		CRDs: []*apiextensionsv1.CustomResourceDefinition{{
			ObjectMeta: metav1.ObjectMeta{Name: "settings.example.io"},
			Spec: apiextensionsv1.CustomResourceDefinitionSpec{
				Group: settingsGK.Group,
				Scope: apiextensionsv1.NamespaceScoped,
				Names: apiextensionsv1.CustomResourceDefinitionNames{
					Kind: settingsGK.Kind, ListKind: "SettingsList", Plural: "settings", Singular: "settings",
				},
				Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
					Name: settingsGK.Version, Served: true, Storage: true,
					Schema: &apiextensionsv1.CustomResourceValidation{OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type: "object", XPreserveUnknownFields: ptr.To(true),
					}},
				}},
			},
		}},
	}
	cfg, err := testEnv.Start()
	Expect(err).NotTo(HaveOccurred())

	scheme := runtime.NewScheme()
	Expect(clientgoscheme.AddToScheme(scheme)).To(Succeed())
	Expect(api.AddToScheme(scheme)).To(Succeed())
	Expect(inventory.AddToScheme(scheme)).To(Succeed())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Client:     client.Options{Cache: &client.CacheOptions{Unstructured: true}},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
	})
	Expect(err).NotTo(HaveOccurred())

	target, err := cluster.New(cfg, func(o *cluster.Options) {
		o.Scheme = scheme
		o.NewClient = func(config *rest.Config, opts client.Options) (client.Client, error) {
			opts.Cache = nil
			return client.New(config, opts)
		}
	})
	Expect(err).NotTo(HaveOccurred())

	driver = newFakeDriver()
	ctx, cancel := context.WithCancel(context.Background())
	stopSuite = cancel
	Expect(SetupIndexes(ctx, mgr)).To(Succeed())
	Expect((&AddOnClassReconciler{
		Client:      mgr.GetClient(),
		APIReader:   mgr.GetAPIReader(),
		ManagerName: managerName,
		Driver:      driver,
	}).SetupWithManager(mgr, controller.Options{})).To(Succeed())
	Expect((&AddOnReconciler{
		Client:      mgr.GetClient(),
		APIReader:   mgr.GetAPIReader(),
		Recorder:    mgr.GetEventRecorder(managerName),
		ManagerName: managerName,
		Driver:      driver,
		Clusters:    envtestTarget{target: target},
		Providers:   envtestTarget{target: target},
		// A steady AddOn is reconciled again only when a watch fires. Specs
		// that change a referenced object therefore exercise the watches.
		Intervals: Intervals{
			Progress:     100 * time.Millisecond,
			Steady:       time.Hour,
			Blocked:      100 * time.Millisecond,
			ConnectGrace: 3 * time.Second,
		},
	}).SetupWithManager(mgr, controller.Options{MaxConcurrentReconciles: 4})).To(Succeed())

	go func() {
		defer GinkgoRecover()
		Expect(mgr.Start(ctx)).To(Succeed())
	}()
})

var _ = AfterSuite(func() {
	if stopSuite != nil {
		stopSuite()
	}
	if testEnv != nil {
		Expect(testEnv.Stop()).To(Succeed())
	}
})
