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

package cmds

import (
	"context"
	"strings"
	"testing"

	"kubeops.dev/dr-controlplane/pkg/leases"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func groupLease(ann map[string]string) *coordinationv1.Lease {
	a := map[string]string{leases.AnnMemberDCs: "dc-a,dc-b"}
	for k, v := range ann {
		a[k] = v
	}
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "primary-dc-g", Namespace: leases.DefaultNamespace, Annotations: a}}
}

func TestRunInitialDC(t *testing.T) {
	cases := []struct {
		name    string
		ann     map[string]string
		to      string
		wantErr string
		want    string // initial-dc after the call
	}{
		{name: "sets the value on a Lease without one", to: "dc-b", want: "dc-b"},
		{name: "rewrites before bootstrap", ann: map[string]string{leases.AnnInitialDC: "dc-a"}, to: "dc-b", want: "dc-b"},
		{name: "same value is a no-op", ann: map[string]string{leases.AnnInitialDC: "dc-b"}, to: "dc-b", want: "dc-b"},
		{name: "refused after bootstrap", ann: map[string]string{leases.AnnInitialDC: "dc-a", leases.AnnBootstrapComplete: "2026-12-29T00:00:00Z"}, to: "dc-b", wantErr: "can no longer be changed", want: "dc-a"},
		{name: "refused for a non-member", ann: map[string]string{leases.AnnInitialDC: "dc-a"}, to: "dc-c", wantErr: "not a Member", want: "dc-a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cs := fake.NewSimpleClientset(groupLease(tc.ann))
			_, err := runInitialDC(context.Background(), cs, leases.DefaultNamespace, leases.GroupScope("g"), tc.to)
			if tc.wantErr == "" && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("want error containing %q, got %v", tc.wantErr, err)
			}
			l, err := cs.CoordinationV1().Leases(leases.DefaultNamespace).Get(context.Background(), "primary-dc-g", metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if got := l.Annotations[leases.AnnInitialDC]; got != tc.want {
				t.Fatalf("initial-dc = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRunInitialDCMissingLease(t *testing.T) {
	_, err := runInitialDC(context.Background(), fake.NewSimpleClientset(), leases.DefaultNamespace, leases.GroupScope("g"), "dc-a")
	if err == nil {
		t.Fatal("want an error when the Lease does not exist")
	}
}
