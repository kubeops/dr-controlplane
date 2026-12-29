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
	"fmt"

	"kubeops.dev/dr-controlplane/pkg/leases"

	"github.com/spf13/cobra"
	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

func newCmdInitialDC() *cobra.Command {
	var (
		kubeconfig string
		namespace  = leases.DefaultNamespace
		group      string
		to         string
	)
	cmd := &cobra.Command{
		Use:   "initial-dc --to <dc> [--group <group>]",
		Short: "Change the data center a scope bootstraps in, before its first bootstrap completes",
		Long: `Rewrite the initial-dc annotation of a scope's primary DC Lease.

Until the hub marks the scope bootstrap-complete, only the initial data center
contends for the Lease, so a fresh database is initialized in one data center
only. Use this when the chosen data center is down at create time. It is
refused once the scope is bootstrapped: from then on use switchover.`,
		DisableAutoGenTag: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if to == "" {
				return fmt.Errorf("--to is required")
			}
			scope := leases.GlobalScope
			if group != "" {
				scope = leases.GroupScope(group)
			}
			cs, err := coreClient(kubeconfig)
			if err != nil {
				return err
			}
			msg, err := runInitialDC(cmd.Context(), cs, namespace, scope, to)
			if err != nil {
				return err
			}
			fmt.Println(msg)
			return nil
		},
	}
	fs := cmd.Flags()
	fs.StringVar(&kubeconfig, "kubeconfig", kubeconfig, "Path to the coordination control plane kubeconfig. Empty means in cluster.")
	fs.StringVar(&namespace, "namespace", namespace, "Namespace holding the coordination Leases.")
	fs.StringVar(&group, "group", group, "Workload group for a Group scoped trigger. Empty selects the global scope.")
	fs.StringVar(&to, "to", to, "Data center to bootstrap the scope in (must be a Member).")
	return cmd
}

// runInitialDC rewrites the scope's initial-dc annotation. It uses an Update on
// the version it read, so a bootstrap-complete stamped in between makes the
// write conflict, and the retry then refuses.
func runInitialDC(ctx context.Context, cs kubernetes.Interface, namespace string, scope leases.Scope, to string) (string, error) {
	name := scope.PrimaryLeaseName()
	cl := cs.CoordinationV1().Leases(namespace)
	var err error
	for attempt := 0; attempt < 5; attempt++ {
		var cur *coordinationv1.Lease
		cur, err = cl.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return "", fmt.Errorf("getting lease %s: %w", name, err)
		}
		if err = checkInitialDCChange(cur, scope, to); err != nil {
			return "", err
		}
		prev := cur.Annotations[leases.AnnInitialDC]
		if prev == to {
			return fmt.Sprintf("initial data center of %s is already %q; nothing to do.", scope.String(), to), nil
		}
		if cur.Annotations == nil {
			cur.Annotations = map[string]string{}
		}
		cur.Annotations[leases.AnnInitialDC] = to
		if _, err = cl.Update(ctx, cur, metav1.UpdateOptions{}); err == nil {
			msg := fmt.Sprintf("initial data center of %s set to %q (was %s). Until the first bootstrap completes only %q contends for the Lease.", scope.String(), to, orDash(prev), to)
			if h := holderOf(cur); h != "" && h != to {
				msg += fmt.Sprintf(" Note: %q holds the Lease now and is never forced out by this; the hub moves it only while no database of the scope has data.", h)
			}
			return msg, nil
		}
		if !apierrors.IsConflict(err) {
			return "", fmt.Errorf("updating lease %s: %w", name, err)
		}
	}
	return "", fmt.Errorf("updating lease %s: %w", name, err)
}

// checkInitialDCChange refuses an initial-dc change once the scope is
// bootstrapped, or to a data center that is not a Member of the scope.
func checkInitialDCChange(l *coordinationv1.Lease, scope leases.Scope, to string) error {
	if done := l.Annotations[leases.AnnBootstrapComplete]; done != "" {
		return fmt.Errorf("scope %s finished its first bootstrap at %s; the initial data center can no longer be changed. To move the primary, use switchover --to %s", scope.String(), done, to)
	}
	if members := l.Annotations[leases.AnnMemberDCs]; !leases.ContainsMember(members, to) {
		return fmt.Errorf("data center %q is not a Member of scope %s (members: %s); only Members can become primary", to, scope.String(), orDash(members))
	}
	return nil
}

func holderOf(l *coordinationv1.Lease) string {
	if l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}
