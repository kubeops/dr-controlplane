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
	"testing"
	"time"

	"kubeops.dev/dr-controlplane/pkg/leases"
	appsv1 "kubeops.dev/petset/apis/apps/v1"

	coordinationv1 "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/utils/ptr"
)

func groupFP(group, initialDC string) *appsv1.FailoverPolicy {
	return &appsv1.FailoverPolicy{FailoverGroupRef: &core.LocalObjectReference{Name: group}, InitialActiveDC: initialDC}
}

func ppAt(name string, created time.Time, fp *appsv1.FailoverPolicy) *appsv1.PlacementPolicy {
	p := pp(name, fp, member("dc-a"), member("dc-b"), arbiter("dc-c"))
	p.CreationTimestamp = metav1.NewTime(created)
	return p
}

func TestDeriveInitialActiveDC(t *testing.T) {
	topo, errs := Derive([]*appsv1.PlacementPolicy{ppAt("pg", time.Now(), groupFP("g", "dc-b"))})
	if len(errs) != 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
	st := topo.Scopes["primary-dc-g"]
	if st.InitialActiveDC != "dc-b" || len(st.InitialActiveDCConflicts) != 0 {
		t.Fatalf("initialActiveDC = %q conflicts = %v, want dc-b and none", st.InitialActiveDC, st.InitialActiveDCConflicts)
	}
}

func TestDeriveInitialActiveDCConflictKeepsFirst(t *testing.T) {
	t0 := time.Now()
	// Listed newest first: the oldest policy must still win.
	pps := []*appsv1.PlacementPolicy{
		ppAt("newer", t0.Add(2*time.Minute), groupFP("g", "dc-a")),
		ppAt("empty", t0.Add(time.Minute), groupFP("g", "")),
		ppAt("same", t0.Add(3*time.Minute), groupFP("g", "dc-b")),
		ppAt("oldest", t0, groupFP("g", "dc-b")),
	}
	topo, errs := Derive(pps)
	if len(errs) != 0 {
		t.Fatalf("a conflict must not reject a policy: %v", errs)
	}
	st := topo.Scopes["primary-dc-g"]
	if st.InitialActiveDC != "dc-b" {
		t.Fatalf("initialActiveDC = %q, want dc-b from the oldest policy", st.InitialActiveDC)
	}
	if len(st.InitialActiveDCConflicts) != 1 || st.InitialActiveDCConflicts[0] != "newer" {
		t.Fatalf("conflicts = %v, want [newer]", st.InitialActiveDCConflicts)
	}
	// Same creation time: name order decides.
	topo, _ = Derive([]*appsv1.PlacementPolicy{ppAt("b", t0, groupFP("g", "dc-a")), ppAt("a", t0, groupFP("g", "dc-b"))})
	if got := topo.Scopes["primary-dc-g"].InitialActiveDC; got != "dc-b" {
		t.Fatalf("initialActiveDC = %q, want dc-b from policy a", got)
	}
}

func TestDeriveIgnoresNonMemberInitialActiveDC(t *testing.T) {
	topo, errs := Derive([]*appsv1.PlacementPolicy{ppAt("pg", time.Now(), groupFP("g", "dc-c"))})
	if len(errs) != 0 {
		t.Fatalf("a bad initialActiveDC must not reject the policy: %v", errs)
	}
	st := topo.Scopes["primary-dc-g"]
	if st.InitialActiveDC != "" {
		t.Fatalf("initialActiveDC = %q, want it ignored (dc-c is an Arbiter)", st.InitialActiveDC)
	}
	if len(st.Members) != 2 {
		t.Fatalf("members = %v, want the scope still managed", st.Members)
	}
}

func TestShouldStampInitialDC(t *testing.T) {
	now := metav1.NewMicroTime(time.Now())
	cases := []struct {
		name  string
		lease *coordinationv1.Lease
		dc    string
		want  bool
	}{
		{name: "never held, no value", lease: &coordinationv1.Lease{}, dc: "dc-a", want: true},
		{name: "empty holder string, no acquireTime", lease: &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("")}}, dc: "dc-a", want: true},
		{name: "scope has no value", lease: &coordinationv1.Lease{}, dc: "", want: false},
		{name: "held", lease: &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("dc-b")}}, dc: "dc-a", want: false},
		{name: "released for handoff (acquireTime set)", lease: &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To(""), AcquireTime: &now}}, dc: "dc-a", want: false},
		{name: "expired after being held", lease: &coordinationv1.Lease{Spec: coordinationv1.LeaseSpec{AcquireTime: &now}}, dc: "dc-a", want: false},
		{name: "already stamped", lease: leaseWith(map[string]string{leases.AnnInitialDC: "dc-b"}), dc: "dc-a", want: false},
		{name: "already stamped with the same value", lease: leaseWith(map[string]string{leases.AnnInitialDC: "dc-a"}), dc: "dc-a", want: false},
		{name: "bootstrap complete", lease: leaseWith(map[string]string{leases.AnnBootstrapComplete: "2026-12-29T00:00:00Z"}), dc: "dc-a", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldStampInitialDC(tc.lease, tc.dc); got != tc.want {
				t.Fatalf("shouldStampInitialDC = %v, want %v", got, tc.want)
			}
		})
	}
}

func leaseWith(ann map[string]string) *coordinationv1.Lease {
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Annotations: ann}}
}

func scopeTopo(initialDC string) *ScopeTopology {
	return &ScopeTopology{Scope: leases.GroupScope("g"), Members: []string{"dc-a", "dc-b"}, Arbiters: []string{"dc-c"}, InitialActiveDC: initialDC}
}

func getLease(t *testing.T, c *Controller, name string) *coordinationv1.Lease {
	t.Helper()
	l, err := c.coord.CoordinationV1().Leases(c.ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestEnsureLeaseStampsInitialDCOnCreate(t *testing.T) {
	c := New(nil, fake.NewSimpleClientset(), "", nil, false)
	if err := c.ensureLease(context.Background(), "primary-dc-g", scopeTopo("dc-b")); err != nil {
		t.Fatal(err)
	}
	l := getLease(t, c, "primary-dc-g")
	if got := l.Annotations[leases.AnnInitialDC]; got != "dc-b" {
		t.Fatalf("initial-dc = %q, want dc-b", got)
	}
	if l.Spec.HolderIdentity != nil {
		t.Fatalf("ensureLease must not set a holder, got %q", *l.Spec.HolderIdentity)
	}

	// Without a value the Lease is created as before, with no initial-dc.
	if err := c.ensureLease(context.Background(), "primary-dc-h", scopeTopo("")); err != nil {
		t.Fatal(err)
	}
	if _, ok := getLease(t, c, "primary-dc-h").Annotations[leases.AnnInitialDC]; ok {
		t.Fatal("initial-dc must not be set when no PlacementPolicy names one")
	}
}

func existingLease(holder *string, acquired bool, ann map[string]string) *coordinationv1.Lease {
	a := map[string]string{
		leases.AnnMemberDCs: "dc-a,dc-b",
		leases.AnnScope:     "g",
	}
	for k, v := range ann {
		a[k] = v
	}
	l := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "primary-dc-g", Namespace: leases.DefaultNamespace, Annotations: a},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: holder},
	}
	if acquired {
		now := metav1.NewMicroTime(time.Now())
		l.Spec.AcquireTime = &now
	}
	return l
}

func TestEnsureLeaseInitialDCOnExistingLease(t *testing.T) {
	cases := []struct {
		name  string
		lease *coordinationv1.Lease
		want  string
	}{
		{name: "never held: stamped", lease: existingLease(nil, false, nil), want: "dc-b"},
		{name: "held: not stamped", lease: existingLease(ptr.To("dc-a"), true, nil), want: ""},
		{name: "held once, now released: not stamped", lease: existingLease(ptr.To(""), true, nil), want: ""},
		{name: "already stamped: never changed", lease: existingLease(nil, false, map[string]string{leases.AnnInitialDC: "dc-a"}), want: "dc-a"},
		{name: "bootstrap complete: not stamped", lease: existingLease(nil, false, map[string]string{leases.AnnBootstrapComplete: "2026-12-29T00:00:00Z"}), want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := New(nil, fake.NewSimpleClientset(tc.lease), "", nil, false)
			if err := c.ensureLease(context.Background(), "primary-dc-g", scopeTopo("dc-b")); err != nil {
				t.Fatal(err)
			}
			if got := getLease(t, c, "primary-dc-g").Annotations[leases.AnnInitialDC]; got != tc.want {
				t.Fatalf("initial-dc = %q, want %q", got, tc.want)
			}
		})
	}
}
