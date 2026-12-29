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

// The addon-webhook command serves the admission webhooks of the AddOn API.
package main

import (
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"

	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	addonwebhook "sigs.k8s.io/cluster-inventory-api/addons/cmd/core/addon-webhook/internal/webhook"
	"sigs.k8s.io/cluster-inventory-api/addons/internal/serverflags"
	api "sigs.k8s.io/cluster-inventory-api/apis/v1alpha1"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(api.AddToScheme(scheme))
}

func main() {
	var (
		probeAddr          string
		certDir            string
		webhookPort        int
		enableCertRotation bool
		namespace          string
		serviceName        string
		secretName         string
		webhookConfigName  string
		servers            serverflags.Options
	)
	servers.BindFlags(flag.CommandLine, "metrics and webhook servers")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.IntVar(&webhookPort, "webhook-port", 9443, "The port the webhook server binds to.")
	flag.StringVar(&certDir, "webhook-cert-path", "/tls",
		"The directory that contains the serving certificate tls.crt and its key tls.key.")
	flag.BoolVar(&enableCertRotation, "enable-cert-rotation", false,
		"Generate and rotate the serving certificate in the Secret and keep the CA bundle "+
			"of the ValidatingWebhookConfiguration current.")
	flag.StringVar(&namespace, "namespace", "", "Namespace of the webhook Service and Secret. Required for rotation.")
	flag.StringVar(&serviceName, "service-name", "", "Name of the webhook Service. Required for rotation.")
	flag.StringVar(&secretName, "secret-name", "", "Name of the Secret that holds the serving certificate. "+
		"Required for rotation.")
	flag.StringVar(&webhookConfigName, "webhook-config-name", "",
		"Name of the ValidatingWebhookConfiguration. Required for rotation.")
	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Metrics:                servers.MetricsOptions(),
		HealthProbeBindAddress: probeAddr,
		WebhookServer: webhook.NewServer(webhook.Options{
			Port: webhookPort, CertDir: certDir, TLSOpts: servers.TLSOptions(),
		}),
	})
	if err != nil {
		setupLog.Error(err, "Unable to create the manager")
		os.Exit(1)
	}

	registerWebhooks := func() {
		if err := addonwebhook.SetupWithManager(mgr); err != nil {
			setupLog.Error(err, "Unable to register the webhooks")
			os.Exit(1)
		}
	}

	// The webhook server needs its certificate when it starts. With rotation
	// the certificate may not exist yet, so the webhooks are registered, and
	// the server thereby started, once the rotator has provided it.
	certsReady := make(chan struct{})
	if enableCertRotation {
		if namespace == "" || serviceName == "" || secretName == "" || webhookConfigName == "" {
			setupLog.Error(errors.New("--namespace, --service-name, --secret-name and --webhook-config-name are required"),
				"Invalid flags for --enable-cert-rotation")
			os.Exit(1)
		}
		if err := rotator.AddRotator(mgr, &rotator.CertRotator{
			SecretKey:      types.NamespacedName{Namespace: namespace, Name: secretName},
			CertDir:        certDir,
			CAName:         "cluster-inventory-addon-webhook-ca",
			CAOrganization: "cluster-inventory-api",
			DNSName:        fmt.Sprintf("%s.%s.svc", serviceName, namespace),
			ExtraDNSNames:  []string{fmt.Sprintf("%s.%s.svc.cluster.local", serviceName, namespace)},
			IsReady:        certsReady,
			Webhooks:       []rotator.WebhookInfo{{Name: webhookConfigName, Type: rotator.Validating}},
			// Every replica serves admission requests, so none of them may
			// depend on another replica being the leader.
			RequireLeaderElection: false,
		}); err != nil {
			setupLog.Error(err, "Unable to set up certificate rotation")
			os.Exit(1)
		}
		go func() {
			<-certsReady
			registerWebhooks()
		}()
	} else {
		close(certsReady)
		registerWebhooks()
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Unable to set up the health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", func(req *http.Request) error {
		select {
		case <-certsReady:
			return mgr.GetWebhookServer().StartedChecker()(req)
		default:
			return errors.New("serving certificate is not ready")
		}
	}); err != nil {
		setupLog.Error(err, "Unable to set up the ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting the manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Unable to run the manager")
		os.Exit(1)
	}
}
