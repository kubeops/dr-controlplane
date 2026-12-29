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

package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"
	"time"

	"kubeops.dev/dr-controlplane/pkg/leases"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// High-water transport (DC-DR Postgres high-water LSN gate, the agent's part).
//
// The primary of the active DC reports its flushed WAL position in a ConfigMap
// on its own spoke. This file carries that report to every other DC:
//
//   - Mirror: only the agent of the DC that HOLDS a scope's primary DC Lease
//     copies each report for that scope onto the Lease as the annotation
//     hw.dr.kubedb.com/<k>. Patched only when the value changed, at most once
//     per highWaterMinPatchInterval per scope. Never removed by any agent: a
//     new holder has no report of its own right after a move, and the record
//     must survive the move. The hub operator removes it when the database is
//     deleted.
//   - Project: every agent (Arbiter included) copies every hw.dr.kubedb.com/<k>
//     annotation of the Lease into its marker ConfigMap as data key hw.<k>, and
//     drops marker hw.* keys whose annotation is gone (markerData, called from
//     upsertMarker).
//
// The agent only transports the record. It never uses it to decide contention;
// the promoting coordinator enforces it.

// highWaterMinPatchInterval bounds the high-water Lease patches per scope.
const highWaterMinPatchInterval = 5 * time.Second

// highWaterMaxReportAge is how old a report may be, by this agent's clock, and
// still be mirrored. The coordinator rewrites its report at least every 60 s
// even when nothing changed (a heartbeat with a fresh recordedAt), so an older
// report means no primary is writing it any more, for example a report
// ConfigMap left on the spoke after its database was deleted. The coordinator
// and the agent run in the same DC, so no cross DC clock is compared.
const highWaterMaxReportAge = 10 * time.Minute

// Data keys of a coordinator high-water report ConfigMap.
const (
	hwDataScope       = "scope"
	hwDataDatabase    = "database"
	hwDataDC          = "dc"
	hwDataLSN         = "lsn"
	hwDataSysID       = "systemIdentifier"
	hwDataTimeline    = "timeline"
	hwDataRecordedAt  = "recordedAt"
	hwDataBudgetBytes = "budgetBytes"
)

// highWaterRecord is the compact JSON value of a hw.dr.kubedb.com/<k> Lease
// annotation and of the matching hw.<k> marker key. Field order is the wire order.
type highWaterRecord struct {
	DB     string `json:"db"`
	DC     string `json:"dc"`
	LSN    string `json:"lsn"`
	SysID  string `json:"sysid"`
	TLI    int64  `json:"tli"`
	At     string `json:"at"`
	Budget *int64 `json:"budget,omitempty"`
}

// highWaterReport is one parsed report ConfigMap.
type highWaterReport struct {
	scope string
	key   string // <k>
	dc    string
	value string // compact JSON highWaterRecord
	at    time.Time
}

var pgLSNPattern = regexp.MustCompile(`^[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}$`)

// parseHighWaterReport turns a report ConfigMap's data into the scope, the
// annotation key part and the JSON value. A malformed report is rejected as a
// whole, so a half written or foreign ConfigMap can never put a bad record on
// the Lease.
func parseHighWaterReport(data map[string]string) (highWaterReport, error) {
	scope := data[hwDataScope]
	if scope == "" {
		return highWaterReport{}, fmt.Errorf("missing %s", hwDataScope)
	}
	db := data[hwDataDatabase]
	ns, name, ok := strings.Cut(db, "/")
	if !ok || ns == "" || name == "" || strings.Contains(name, "/") {
		return highWaterReport{}, fmt.Errorf("%s %q is not <namespace>/<name>", hwDataDatabase, db)
	}
	lsn := data[hwDataLSN]
	if !pgLSNPattern.MatchString(lsn) {
		return highWaterReport{}, fmt.Errorf("%s %q is not X/Y", hwDataLSN, lsn)
	}
	sysid := data[hwDataSysID]
	if _, err := strconv.ParseUint(sysid, 10, 64); err != nil {
		return highWaterReport{}, fmt.Errorf("%s %q is not a decimal number", hwDataSysID, sysid)
	}
	tli, err := strconv.ParseInt(data[hwDataTimeline], 10, 64)
	if err != nil || tli <= 0 {
		return highWaterReport{}, fmt.Errorf("%s %q is not a positive decimal number", hwDataTimeline, data[hwDataTimeline])
	}
	recordedAt := data[hwDataRecordedAt]
	at, err := time.Parse(time.RFC3339, recordedAt)
	if err != nil {
		return highWaterReport{}, fmt.Errorf("%s %q is not RFC3339", hwDataRecordedAt, recordedAt)
	}
	rec := highWaterRecord{
		DB:    db,
		DC:    data[hwDataDC],
		LSN:   lsn,
		SysID: sysid,
		TLI:   tli,
		At:    recordedAt,
	}
	if b, ok := data[hwDataBudgetBytes]; ok && b != "" {
		v, err := strconv.ParseInt(b, 10, 64)
		if err != nil || v < 0 {
			return highWaterReport{}, fmt.Errorf("%s %q is not a non-negative decimal number", hwDataBudgetBytes, b)
		}
		rec.Budget = &v
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return highWaterReport{}, err
	}
	return highWaterReport{
		scope: scope,
		key:   leases.HighWaterKey(ns, name),
		dc:    rec.DC,
		value: string(raw),
		at:    at,
	}, nil
}

// highWaterMirrorDecision is the pure decision behind reconcileHighWater for
// one scope: which hw.dr.kubedb.com/<k> annotations (keyed by <k>) the agent
// of DC dc must set on the scope's Lease now. Nil means no write.
//
//   - Holder guard: a DC that is not the scope's last observed holder never
//     writes, matching overrideDecision.
//   - Previous term guard: a report recorded before this DC acquired the Lease
//     is left out. It is what this DC's primary said in an earlier term, and
//     mirroring it right after the Lease came back would hide the newer record
//     the other DC wrote meanwhile, which is exactly the record a promoting
//     coordinator here needs. Both times come from this DC (its agent stamps
//     acquireTime, its coordinator stamps recordedAt), so no cross DC clock is
//     compared. acquireTime is truncated to the second because recordedAt has
//     second precision.
//   - Own DC only: a report naming another DC is left out. The ConfigMap lives
//     on this DC's spoke, so it can only be this DC's primary talking; a record
//     carrying another DC's name would make that DC's coordinator skip the gate.
//   - Freshness: a report recorded more than highWaterMaxReportAge before now
//     is left out, so a report nobody heartbeats any more (a deleted database)
//     is not put back after the hub operator removes its annotation.
//   - Change only: a report whose value equals the observed annotation is left out.
//   - Rate limit: nothing is written within highWaterMinPatchInterval of the
//     last write for this scope.
//
// Keys only ever get set, never removed.
func highWaterMirrorDecision(holder, dc string, acquired time.Time, observed map[string]string, reports []highWaterReport, lastPatch, now time.Time) map[string]string {
	if holder == "" || holder != dc {
		return nil
	}
	if !lastPatch.IsZero() && now.Sub(lastPatch) < highWaterMinPatchInterval {
		return nil
	}
	cutoff := acquired.Truncate(time.Second)
	newest := map[string]highWaterReport{}
	for _, r := range reports {
		if r.dc != dc {
			continue
		}
		if now.Sub(r.at) > highWaterMaxReportAge {
			continue
		}
		if !acquired.IsZero() && r.at.Before(cutoff) {
			continue
		}
		if prev, ok := newest[r.key]; ok && !r.at.After(prev.at) {
			continue
		}
		newest[r.key] = r
	}
	var patch map[string]string
	for k, r := range newest {
		if v, ok := observed[k]; ok && v == r.value {
			continue
		}
		if patch == nil {
			patch = map[string]string{}
		}
		patch[k] = r.value
	}
	return patch
}

// markerData returns the marker ConfigMap data for cur: the base keys set to
// base, the hw.* keys made equal to hw (keyed by <k>), and every other key of
// cur left as is. changed reports whether the result differs from cur.
func markerData(cur, base, hw map[string]string) (map[string]string, bool) {
	next := make(map[string]string, len(cur)+len(base)+len(hw))
	for k, v := range cur {
		if strings.HasPrefix(k, leases.HighWaterMarkerKeyPrefix) {
			if _, ok := hw[strings.TrimPrefix(k, leases.HighWaterMarkerKeyPrefix)]; !ok {
				continue
			}
		}
		next[k] = v
	}
	maps.Copy(next, base)
	for k, v := range hw {
		next[leases.HighWaterMarkerKey(k)] = v
	}
	return next, !maps.Equal(cur, next)
}

// reconcileHighWater mirrors this DC's high-water report ConfigMaps onto the
// primary DC Leases this DC holds. It reads the reports through the writer
// manager's cached client (the marker namespace is already cached) and runs
// only on the writer replica, from the projector tick.
func (a *Agent) reconcileHighWater(ctx context.Context) {
	var list core.ConfigMapList
	if err := a.spoke.List(
		ctx, &list,
		client.InNamespace(a.opts.MarkerNamespace),
		client.MatchingLabels{leases.HighWaterConfigMapLabel: "true"},
	); err != nil {
		klog.V(3).ErrorS(err, "failed to list high-water report ConfigMaps", "dcdr.dc", a.opts.DCName)
		return
	}
	if len(list.Items) == 0 {
		return
	}

	byScope := map[string][]highWaterReport{}
	for i := range list.Items {
		cm := &list.Items[i]
		r, err := parseHighWaterReport(cm.Data)
		if err != nil {
			klog.V(3).InfoS("skipping malformed high-water report ConfigMap", "dcdr.dc", a.opts.DCName, "configmap", cm.Name, "reason", err.Error())
			continue
		}
		byScope[r.scope] = append(byScope[r.scope], r)
	}

	now := time.Now()
	for scope, reports := range byScope {
		a.mu.Lock()
		st, ok := a.holders[scope]
		last := a.hwLastPatch[scope]
		a.mu.Unlock()
		if !ok {
			continue
		}
		patch := highWaterMirrorDecision(st.dc, a.opts.DCName, st.acquired, st.hw, reports, last, now)
		if len(patch) == 0 {
			continue
		}
		a.mu.Lock()
		a.hwLastPatch[scope] = now
		a.mu.Unlock()
		a.patchHighWater(ctx, scope, patch)
	}
}

// patchHighWater sets the given hw.dr.kubedb.com/<k> annotations on the Lease.
// Same coordination plane client and merge patch shape as patchOverrideHold.
// It only ever sets keys; it never sends a null, so no hw annotation is removed.
func (a *Agent) patchHighWater(ctx context.Context, leaseName string, records map[string]string) {
	ann := make(map[string]any, len(records))
	for k, v := range records {
		ann[leases.HighWaterAnnotationPrefix+k] = v
	}
	raw, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": ann},
	})
	if err != nil {
		return
	}
	if _, err := a.cs.CoordinationV1().Leases(a.opts.Namespace).
		Patch(ctx, leaseName, types.MergePatchType, raw, metav1.PatchOptions{}); err != nil {
		klog.V(3).ErrorS(err, "failed to mirror high-water records onto the Lease", "dcdr.scope", leaseName, "dcdr.dc", a.opts.DCName)
		return
	}
	klog.V(4).InfoS("mirrored high-water records onto the Lease", "dcdr.scope", leaseName, "dcdr.dc", a.opts.DCName, "records", len(records))
}
