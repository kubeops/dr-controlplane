/*
Copyright AppsCode Inc. and Contributors.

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

package topology

import (
	"context"
	"encoding/json"
	"time"

	"kubeops.dev/dr-controlplane/pkg/leases"
	appsv1 "kubeops.dev/petset/apis/apps/v1"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// PlacementPolicyGVR is the cluster scoped PlacementPolicy resource on the hub.
var PlacementPolicyGVR = schema.GroupVersionResource{
	Group:    appsv1.GroupName,
	Version:  "v1",
	Resource: "placementpolicies",
}

// Controller watches PlacementPolicy on the hub and ensures a primary DC Lease
// for each trigger scope on the coordination control plane.
type Controller struct {
	hub      dynamic.Interface
	coord    kubernetes.Interface
	ns       string
	resync   time.Duration
	regionOf func(string) string
	// requireSpread refuses to manage a scope that does not span >= 3 failure domains.
	requireSpread bool
	// nsEnsured caches that the coordination namespace has been confirmed to exist, so
	// the check costs one API call per process rather than one per resync. Only ever
	// read/written from reconcile, which runs single threaded.
	nsEnsured bool
}

// New builds a topology Controller. hub reads PlacementPolicies, coord writes Leases.
func New(hub dynamic.Interface, coord kubernetes.Interface, ns string, regionOf func(string) string, requireSpread bool) *Controller {
	if ns == "" {
		ns = leases.DefaultNamespace
	}
	return &Controller{
		hub:           hub,
		coord:         coord,
		ns:            ns,
		resync:        2 * time.Minute,
		regionOf:      regionOf,
		requireSpread: requireSpread,
	}
}

// Run starts the informer and reconcile loop until ctx is done.
func (c *Controller) Run(ctx context.Context) error {
	factory := dynamicinformer.NewDynamicSharedInformerFactory(c.hub, c.resync)
	gi := factory.ForResource(PlacementPolicyGVR)
	informer := gi.Informer()
	lister := gi.Lister()

	trigger := make(chan struct{}, 1)
	enqueue := func(any) {
		select {
		case trigger <- struct{}{}:
		default:
		}
	}
	_, _ = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    enqueue,
		UpdateFunc: func(_, obj any) { enqueue(obj) },
		DeleteFunc: enqueue,
	})

	factory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), informer.HasSynced) {
		return ctx.Err()
	}
	klog.InfoS("topology controller running", "namespace", c.ns)

	ticker := time.NewTicker(c.resync)
	defer ticker.Stop()
	c.reconcile(ctx, lister)
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-trigger:
			c.reconcile(ctx, lister)
		case <-ticker.C:
			c.reconcile(ctx, lister)
		}
	}
}

func (c *Controller) reconcile(ctx context.Context, lister cache.GenericLister) {
	objs, err := lister.List(labels.Everything())
	if err != nil {
		klog.ErrorS(err, "failed to list PlacementPolicies")
		return
	}
	pps := make([]*appsv1.PlacementPolicy, 0, len(objs))
	for _, o := range objs {
		u, ok := o.(*unstructured.Unstructured)
		if !ok {
			continue
		}
		pp := &appsv1.PlacementPolicy{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pp); err != nil {
			klog.ErrorS(err, "failed to convert PlacementPolicy", "name", u.GetName())
			continue
		}
		pps = append(pps, pp)
	}

	topo, errs := Derive(pps)
	for _, e := range errs {
		klog.ErrorS(e, "skipping invalid PlacementPolicy failover config")
	}
	if err := c.ensureNamespace(ctx); err != nil {
		// Without the namespace every ensureLease below fails with "namespaces not
		// found", so stop here and report once rather than once per scope.
		klog.ErrorS(err, "failed to ensure the coordination namespace; cannot manage Leases", "namespace", c.ns)
		return
	}
	for name, st := range topo.Scopes {
		if c.requireSpread {
			if err := st.ValidateSpread(c.regionOf); err != nil {
				klog.ErrorS(err, "refusing to manage scope without sufficient failure domain spread", "lease", name)
				continue
			}
		}
		if err := c.ensureLease(ctx, name, st); err != nil {
			klog.ErrorS(err, "failed to ensure primary DC Lease", "lease", name)
		}
	}
}

// ensureNamespace makes sure the namespace that holds the Leases exists ON THE
// COORDINATION CONTROL PLANE.
//
// That control plane is a separate apiserver with its own object store, so the namespace
// the chart creates in the hosting cluster does not exist there. On a control plane built
// against empty etcd (a first install, or any rebuild after losing it) the namespace is
// simply absent, and every Lease write fails forever with:
//
//	failed to ensure primary DC Lease  err="namespaces \"dc-failover\" not found"
//
// which leaves the whole DR service inert: no primary DC Lease is ever created, so no
// agent can hold one, so no data center is ever active. Observed live on a full rebuild.
// Creating it here is idempotent and keeps the fix next to the only component that needs
// it, rather than requiring an out of band kubectl against the control plane.
func (c *Controller) ensureNamespace(ctx context.Context) error {
	if c.nsEnsured {
		return nil
	}
	if _, err := c.coord.CoreV1().Namespaces().Get(ctx, c.ns, metav1.GetOptions{}); err == nil {
		c.nsEnsured = true
		return nil
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	_, err := c.coord.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: c.ns},
	}, metav1.CreateOptions{})
	if err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	klog.InfoS("created the coordination namespace on the control plane", "namespace", c.ns)
	c.nsEnsured = true
	return nil
}

// ensureLease creates or annotates the primary DC Lease without touching the
// spec the agents manage (holderIdentity, renewTime).
func (c *Controller) ensureLease(ctx context.Context, name string, st *ScopeTopology) error {
	ann := map[string]string{
		leases.AnnMemberDCs: leases.FormatMemberDCs(st.Members),
		leases.AnnScope:     ScopeAnnotationValue(st.Scope),
	}
	cl := c.coord.CoordinationV1().Leases(c.ns)

	cur, err := cl.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		if st.InitialActiveDC != "" {
			ann[leases.AnnInitialDC] = st.InitialActiveDC
		}
		l := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{
				Name:        name,
				Namespace:   c.ns,
				Labels:      map[string]string{leases.LabelManagedBy: leases.ValueManagedBy},
				Annotations: ann,
			},
		}
		if _, err := cl.Create(ctx, l, metav1.CreateOptions{}); err != nil {
			return err
		}
		klog.InfoS("created primary DC Lease", "lease", name, "members", ann[leases.AnnMemberDCs], "initialDC", ann[leases.AnnInitialDC])
		return nil
	}
	if err != nil {
		return err
	}

	stamp := shouldStampInitialDC(cur, st.InitialActiveDC)
	if stamp {
		ann[leases.AnnInitialDC] = st.InitialActiveDC
	} else if have := cur.Annotations[leases.AnnInitialDC]; st.InitialActiveDC != "" && have != st.InitialActiveDC {
		klog.V(2).InfoS("not changing the primary DC Lease initial-dc: it is stamped once, at creation or before the Lease is first held",
			"lease", name, "initialDC", have, "placementPolicies", st.InitialActiveDC)
	}

	if annotationsContain(cur.Annotations, ann) {
		return nil
	}
	meta := map[string]any{"annotations": ann}
	if stamp && cur.ResourceVersion != "" {
		// Precondition on the version read above, so an agent that acquires the
		// Lease in between makes this patch fail instead of stamping a held Lease.
		meta["resourceVersion"] = cur.ResourceVersion
	}
	patch := map[string]any{"metadata": meta}
	raw, err := json.Marshal(patch)
	if err != nil {
		return err
	}
	if _, err := cl.Patch(ctx, name, types.MergePatchType, raw, metav1.PatchOptions{}); err != nil {
		return err
	}
	klog.InfoS("updated primary DC Lease annotations", "lease", name, "members", ann[leases.AnnMemberDCs], "initialDC", ann[leases.AnnInitialDC])
	return nil
}

// shouldStampInitialDC reports whether ensureLease may write the initial-dc
// annotation on an existing Lease: only when the scope has a value, the Lease
// has none yet, it was never held (no holderIdentity and no acquireTime; a
// handoff release always sets acquireTime) and the scope is not bootstrapped.
// Once written, initial-dc is never changed here; only the CLI rewrites it.
func shouldStampInitialDC(l *coordinationv1.Lease, initialDC string) bool {
	if initialDC == "" || l == nil {
		return false
	}
	if l.Annotations[leases.AnnInitialDC] != "" || l.Annotations[leases.AnnBootstrapComplete] != "" {
		return false
	}
	if l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity != "" {
		return false
	}
	return l.Spec.AcquireTime == nil
}

func annotationsContain(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}
