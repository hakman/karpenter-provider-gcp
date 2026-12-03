/*
Copyright 2026 The Karpenter GCP Authors.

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

package csr

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	certv1 "k8s.io/api/certificates/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// registerManager is the part of a manager that Register uses. It keeps the
// controller that Register adds, so that the test can start it.
type registerManager struct {
	manager.Manager
	passCounter
	csrInformer
	controller manager.Runnable
}

func (m *registerManager) GetClient() client.Client   { return &m.passCounter }
func (m *registerManager) GetCache() cache.Cache      { return &m.csrInformer }
func (m *registerManager) GetScheme() *runtime.Scheme { return scheme.Scheme }
func (m *registerManager) GetLogger() logr.Logger     { return logr.Discard() }
func (m *registerManager) GetControllerOptions() config.Controller {
	// Controller names are unique per process; this lets the test run more than once.
	return config.Controller{SkipNameValidation: new(true)}
}

func (m *registerManager) Add(controller manager.Runnable) error {
	m.controller = controller
	return nil
}

// passCounter is the manager client. Each reconcile pass lists the CSRs once.
type passCounter struct {
	client.Client
	passes atomic.Int64
}

func (c *passCounter) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	if _, ok := list.(*certv1.CertificateSigningRequestList); ok {
		c.passes.Add(1)
	}
	return nil
}

// csrInformer is the manager cache and its CSR informer. It keeps the event
// handler of the controller, so that the test can send CSR events to it.
type csrInformer struct {
	cache.Cache
	cache.Informer
	handler toolscache.ResourceEventHandler
}

func (i *csrInformer) GetInformer(context.Context, client.Object, ...cache.InformerGetOption) (cache.Informer, error) {
	return i, nil
}

func (i *csrInformer) AddEventHandlerWithOptions(handler toolscache.ResourceEventHandler, _ toolscache.HandlerOptions) (toolscache.ResourceEventHandlerRegistration, error) {
	i.handler = handler
	return i, nil
}

func (i *csrInformer) WaitForCacheSync(context.Context) bool { return true }
func (i *csrInformer) HasSynced() bool                       { return true }

// The controller reconciles all CSRs in one pass and repeats the pass every
// 30 seconds. A CSR event starts a pass at once. The number of CSRs the
// process has seen must not change the rate of the periodic passes.
//
// The test runs on the fake clock of synctest: Wait returns when the
// controller is idle, and Sleep moves the clock forward.
func TestRegisterRunsOnePeriodicPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mgr := &registerManager{}
		require.NoError(t, NewController(nil).Register(t.Context(), mgr))
		go func() { assert.NoError(t, mgr.controller.Start(t.Context())) }()
		synctest.Wait()

		mgr.handler.OnAdd(&certv1.CertificateSigningRequest{ObjectMeta: metav1.ObjectMeta{Name: "csr-0"}}, false)
		synctest.Wait()
		require.EqualValues(t, 1, mgr.passes.Load(), "passes after one CSR event")

		for i := range 50 {
			csr := &certv1.CertificateSigningRequest{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("csr-%d", i)}}
			mgr.handler.OnAdd(csr, false)
			mgr.handler.OnDelete(csr)
		}

		// The events start the 30 second period. Put the window edges between two passes.
		time.Sleep(15 * time.Second)
		before := mgr.passes.Load()
		time.Sleep(5 * time.Minute)
		require.EqualValues(t, 10, mgr.passes.Load()-before, "passes in 5 minutes")
	})
}
