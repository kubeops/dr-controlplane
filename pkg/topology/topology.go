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

// Package topology derives the DC failover topology from the workloads'
// PlacementPolicy objects: for each trigger scope (the global one plus each named
// group) it computes which data centers are Members (primary DC Lease candidates)
// and which are Arbiters or Witnesses.
package topology

import (
	"fmt"
	"sort"

	"kubeops.dev/dr-controlplane/pkg/leases"
	appsv1 "kubeops.dev/petset/apis/apps/v1"

	"k8s.io/klog/v2"
)

// ScopeTopology is the resolved set of data centers for one trigger scope.
type ScopeTopology struct {
	Scope     leases.Scope
	Members   []string // primary eligible, the Lease candidates
	Arbiters  []string // vote only, no data, never primary
	Witnesses []string // data bearing, never primary

	// InitialActiveDC is the scope's failoverPolicy.initialActiveDC, empty when
	// no PlacementPolicy of the scope sets one. When several disagree, the first
	// (oldest PlacementPolicy, then by name) wins; see InitialActiveDCConflicts.
	InitialActiveDC string
	// InitialActiveDCConflicts lists the PlacementPolicies whose
	// initialActiveDC disagrees with InitialActiveDC. Reported, never acted on.
	InitialActiveDCConflicts []string
	// initialActiveDCFrom is the PlacementPolicy InitialActiveDC came from.
	initialActiveDCFrom string
}

// AllClusters returns every data center participating in the scope.
func (st *ScopeTopology) AllClusters() []string {
	out := append([]string{}, st.Members...)
	out = append(out, st.Arbiters...)
	out = append(out, st.Witnesses...)
	return out
}

// ValidateSpread checks that the scope's data centers span at least three
// distinct failure domains (regions), so a single domain loss leaves a quorum.
// regionOf maps a cluster name to its region; when nil, each cluster is treated
// as its own region.
func (st *ScopeTopology) ValidateSpread(regionOf func(string) string) error {
	regions := map[string]struct{}{}
	for _, c := range st.AllClusters() {
		r := c
		if regionOf != nil {
			r = regionOf(c)
		}
		regions[r] = struct{}{}
	}
	if len(regions) < 3 {
		return fmt.Errorf("scope %s spans %d failure domain(s), need at least 3 (for example two Members plus one Arbiter, or three Members)", st.Scope, len(regions))
	}
	return nil
}

// validateForLease checks what a primary DC Lease depends on: the roles, the
// number of Members, the failover mode and the group reference.
//
// It deliberately does not call ClusterSpreadConstraint.Validate. That one also
// requires replicaIndices on every Member and Witness rule, which is a rule about
// how a PetSet spreads its pods, not about DC failover. A PlacementPolicy that is
// not a PetSet's (a CattleSet's: a stateless application has no replica
// indices) was rejected by it, so its scope never got a Lease and the
// application could never follow its database. The PetSet webhook still enforces
// the indices for PetSets.
func validateForLease(c *appsv1.ClusterSpreadConstraint) error {
	if c == nil || c.FailoverPolicy == nil {
		return nil
	}
	// Everything petset's Validate checks, minus the replicaIndices rules, so no
	// policy that was accepted before is rejected now.
	members, others := 0, 0
	for i := range c.DistributionRules {
		r := &c.DistributionRules[i]
		switch r.Role {
		case "", appsv1.DCRoleMember:
			members++
		case appsv1.DCRoleArbiter, appsv1.DCRoleWitness:
			others++
		default:
			return fmt.Errorf("distributionRule for cluster %q has unknown role %q", r.ClusterName, r.Role)
		}
	}
	if members < 2 {
		return fmt.Errorf("DC/DR requires at least two Member data centers, found %d", members)
	}
	fp := c.FailoverPolicy
	if fp.FailoverGroupRef != nil && fp.FailoverGroupRef.Name == "" {
		return fmt.Errorf("failoverGroupRef.name must not be empty")
	}
	switch fp.Mode {
	case "":
	case appsv1.FailoverModeTwoDC:
		if members != 2 || others < 1 {
			return fmt.Errorf("mode TwoDC requires exactly two Members and at least one Arbiter or Witness, found members=%d others=%d", members, others)
		}
	case appsv1.FailoverModeThreeDC:
		if members < 3 {
			return fmt.Errorf("mode ThreeDC requires at least three Members, found %d", members)
		}
	default:
		return fmt.Errorf("mode must be TwoDC or ThreeDC, got %q", fp.Mode)
	}
	return nil
}

// Topology is the resolved set of scopes, keyed by their primary DC Lease name.
type Topology struct {
	Scopes map[string]*ScopeTopology
}

// NewTopology returns an empty Topology.
func NewTopology() *Topology {
	return &Topology{Scopes: map[string]*ScopeTopology{}}
}

func (t *Topology) add(pp *appsv1.PlacementPolicy) error {
	csc := pp.Spec.ClusterSpreadConstraint
	if csc == nil || csc.FailoverPolicy == nil {
		return nil
	}
	if err := validateForLease(csc); err != nil {
		return fmt.Errorf("PlacementPolicy %q: %w", pp.Name, err)
	}

	scope := ScopeOf(csc.FailoverPolicy)

	name := scope.PrimaryLeaseName()
	st := t.Scopes[name]
	if st == nil {
		st = &ScopeTopology{Scope: scope}
		t.Scopes[name] = st
	}
	if dc := csc.FailoverPolicy.InitialActiveDC; dc != "" {
		switch {
		case !csc.IsMemberDC(dc):
			// The CRD and the PetSet webhook reject this; an older CRD may not.
			// Ignore the value, keep the policy.
			klog.ErrorS(nil, "ignoring failoverPolicy.initialActiveDC that is not a Member of its own PlacementPolicy",
				"placementPolicy", pp.Name, "initialActiveDC", dc, "lease", name)
		case st.InitialActiveDC == "":
			st.InitialActiveDC = dc
			st.initialActiveDCFrom = pp.Name
		case st.InitialActiveDC != dc:
			st.InitialActiveDCConflicts = append(st.InitialActiveDCConflicts, pp.Name)
			klog.ErrorS(nil, "PlacementPolicies of one failover scope disagree on initialActiveDC; keeping the first",
				"lease", name, "kept", st.InitialActiveDC, "keptFrom", st.initialActiveDCFrom,
				"ignored", dc, "ignoredFrom", pp.Name)
		}
	}
	for i := range csc.DistributionRules {
		r := &csc.DistributionRules[i]
		switch r.Role {
		case appsv1.DCRoleArbiter:
			st.Arbiters = appendUnique(st.Arbiters, r.ClusterName)
		case appsv1.DCRoleWitness:
			st.Witnesses = appendUnique(st.Witnesses, r.ClusterName)
		default: // "" or Member
			st.Members = appendUnique(st.Members, r.ClusterName)
		}
	}
	return nil
}

// Derive builds a Topology from a set of PlacementPolicies. It returns the
// topology plus any per policy validation errors (a bad policy is skipped, not fatal).
//
// Policies are visited oldest first (creationTimestamp, then name), so when the
// PlacementPolicies of one scope disagree on initialActiveDC the choice is
// stable: the oldest wins and the rest are logged as conflicts.
func Derive(pps []*appsv1.PlacementPolicy) (*Topology, []error) {
	t := NewTopology()
	var errs []error
	ordered := append([]*appsv1.PlacementPolicy{}, pps...)
	sort.SliceStable(ordered, func(i, j int) bool {
		ti, tj := ordered[i].CreationTimestamp, ordered[j].CreationTimestamp
		if !ti.Equal(&tj) {
			return ti.Before(&tj)
		}
		return ordered[i].Name < ordered[j].Name
	})
	for _, pp := range ordered {
		if err := t.add(pp); err != nil {
			errs = append(errs, err)
		}
	}
	for _, st := range t.Scopes {
		sort.Strings(st.Members)
		sort.Strings(st.Arbiters)
		sort.Strings(st.Witnesses)
	}
	return t, errs
}

// ScopeOf returns the failover scope a FailoverPolicy selects: the named
// FailoverGroup's primary-dc-<group> Lease, or the global primary-dc Lease when
// failoverGroupRef is unset.
func ScopeOf(fp *appsv1.FailoverPolicy) leases.Scope {
	if fp != nil && fp.FailoverGroupRef != nil && fp.FailoverGroupRef.Name != "" {
		return leases.GroupScope(fp.FailoverGroupRef.Name)
	}
	return leases.GlobalScope
}

// ScopeAnnotationValue renders a scope for the AnnScope annotation.
func ScopeAnnotationValue(s leases.Scope) string {
	if s.IsGlobal() {
		return "global"
	}
	return s.Group
}

func appendUnique(s []string, v string) []string {
	for _, x := range s {
		if x == v {
			return s
		}
	}
	return append(s, v)
}
