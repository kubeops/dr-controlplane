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
	"maps"
	"strings"
	"testing"
	"time"
)

func validReport() map[string]string {
	return map[string]string{
		"scope":            "primary-dc-pg-rel",
		"database":         "demo/pg-rel",
		"dc":               "dc-a",
		"lsn":              "0/3000148",
		"systemIdentifier": "7451234567890123456",
		"timeline":         "3",
		"recordedAt":       "2026-12-29T10:00:05Z",
	}
}

func TestParseHighWaterReport(t *testing.T) {
	r, err := parseHighWaterReport(validReport())
	if err != nil {
		t.Fatalf("valid report rejected: %v", err)
	}
	want := `{"db":"demo/pg-rel","dc":"dc-a","lsn":"0/3000148","sysid":"7451234567890123456","tli":3,"at":"2026-12-29T10:00:05Z"}`
	if r.scope != "primary-dc-pg-rel" || r.key != "demo.pg-rel" || r.dc != "dc-a" || r.value != want {
		t.Fatalf("parsed = %+v, want scope primary-dc-pg-rel key demo.pg-rel value %s", r, want)
	}

	withBudget := validReport()
	withBudget["budgetBytes"] = "1048576"
	r, err = parseHighWaterReport(withBudget)
	if err != nil {
		t.Fatalf("report with budget rejected: %v", err)
	}
	if !strings.HasSuffix(r.value, `,"budget":1048576}`) {
		t.Fatalf("budget not carried: %s", r.value)
	}

	long := validReport()
	long["database"] = "demo/" + strings.Repeat("x", 80)
	r, err = parseHighWaterReport(long)
	if err != nil {
		t.Fatalf("long name rejected: %v", err)
	}
	if !strings.HasPrefix(r.key, "h-") || len(r.key) != 18 {
		t.Fatalf("long name key = %q, want the hash fallback", r.key)
	}

	bad := []struct {
		name string
		key  string
		val  string
	}{
		{"no scope", "scope", ""},
		{"database without a slash", "database", "pg-rel"},
		{"database with an empty name", "database", "demo/"},
		{"lsn not X/Y", "lsn", "3000148"},
		{"sysid not decimal", "systemIdentifier", "abc"},
		{"timeline zero", "timeline", "0"},
		{"timeline missing", "timeline", ""},
		{"recordedAt not RFC3339", "recordedAt", "yesterday"},
		{"budget negative", "budgetBytes", "-1"},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			d := validReport()
			d[tc.key] = tc.val
			if _, err := parseHighWaterReport(d); err == nil {
				t.Fatalf("malformed report accepted: %s=%q", tc.key, tc.val)
			}
		})
	}
}

func TestHighWaterMirrorDecision(t *testing.T) {
	acquired := time.Date(2026, 12, 29, 10, 0, 0, 500_000_000, time.UTC)
	now := acquired.Add(time.Minute)
	rep := func(key, dc, value string, at time.Time) highWaterReport {
		return highWaterReport{scope: "primary-dc-pg-rel", key: key, dc: dc, value: value, at: at}
	}
	fresh := acquired.Add(10 * time.Second)

	cases := []struct {
		name      string
		holder    string
		observed  map[string]string
		reports   []highWaterReport
		lastPatch time.Time
		want      map[string]string
	}{
		{
			name:    "holder with a new report: set it",
			holder:  "dc-a",
			reports: []highWaterReport{rep("demo.pg", "dc-a", "v1", fresh)},
			want:    map[string]string{"demo.pg": "v1"},
		},
		{
			name:    "non-holder never writes",
			holder:  "dc-b",
			reports: []highWaterReport{rep("demo.pg", "dc-a", "v1", fresh)},
		},
		{
			name:    "no holder observed: never writes",
			holder:  "",
			reports: []highWaterReport{rep("demo.pg", "dc-a", "v1", fresh)},
		},
		{
			name:     "unchanged value: no patch",
			holder:   "dc-a",
			observed: map[string]string{"demo.pg": "v1"},
			reports:  []highWaterReport{rep("demo.pg", "dc-a", "v1", fresh)},
		},
		{
			name:     "changed value: patch only the changed key",
			holder:   "dc-a",
			observed: map[string]string{"demo.pg": "v1", "demo.other": "o1"},
			reports:  []highWaterReport{rep("demo.pg", "dc-a", "v2", fresh), rep("demo.other", "dc-a", "o1", fresh)},
			want:     map[string]string{"demo.pg": "v2"},
		},
		{
			name:      "changed value within the rate limit: wait",
			holder:    "dc-a",
			observed:  map[string]string{"demo.pg": "v1"},
			reports:   []highWaterReport{rep("demo.pg", "dc-a", "v2", fresh)},
			lastPatch: now.Add(-4 * time.Second),
		},
		{
			name:      "changed value after the rate limit: patch",
			holder:    "dc-a",
			observed:  map[string]string{"demo.pg": "v1"},
			reports:   []highWaterReport{rep("demo.pg", "dc-a", "v2", fresh)},
			lastPatch: now.Add(-5 * time.Second),
			want:      map[string]string{"demo.pg": "v2"},
		},
		{
			name:     "report from before this DC acquired the Lease: left out",
			holder:   "dc-a",
			observed: map[string]string{"demo.pg": "from-dc-b"},
			reports:  []highWaterReport{rep("demo.pg", "dc-a", "stale", acquired.Add(-2*time.Second))},
		},
		{
			name:    "report in the same second as the acquisition: kept",
			holder:  "dc-a",
			reports: []highWaterReport{rep("demo.pg", "dc-a", "v1", acquired.Truncate(time.Second))},
			want:    map[string]string{"demo.pg": "v1"},
		},
		{
			name:    "report naming another DC: left out",
			holder:  "dc-a",
			reports: []highWaterReport{rep("demo.pg", "dc-b", "v1", fresh)},
		},
		{
			name:    "two reports for one key: the newest wins",
			holder:  "dc-a",
			reports: []highWaterReport{rep("demo.pg", "dc-a", "new", fresh.Add(time.Second)), rep("demo.pg", "dc-a", "old", fresh)},
			want:    map[string]string{"demo.pg": "new"},
		},
		{
			name:     "a key with no report is never removed",
			holder:   "dc-a",
			observed: map[string]string{"demo.gone": "g1"},
			reports:  []highWaterReport{rep("demo.pg", "dc-a", "v1", fresh)},
			want:     map[string]string{"demo.pg": "v1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := highWaterMirrorDecision(tc.holder, "dc-a", acquired, tc.observed, tc.reports, tc.lastPatch, now)
			if !maps.Equal(got, tc.want) {
				t.Fatalf("highWaterMirrorDecision = %v, want %v", got, tc.want)
			}
		})
	}

	// Report age, tested on a Lease without an acquireTime so only the age
	// guard applies.
	ageCases := []struct {
		name string
		at   time.Time
		want map[string]string
	}{
		{"older than the max report age: left out", now.Add(-highWaterMaxReportAge - time.Second), nil},
		{"exactly at the max report age: kept", now.Add(-highWaterMaxReportAge), map[string]string{"demo.pg": "v1"}},
		{"a deleted database's report an hour old is not put back", now.Add(-time.Hour), nil},
	}
	for _, tc := range ageCases {
		t.Run("age/"+tc.name, func(t *testing.T) {
			got := highWaterMirrorDecision("dc-a", "dc-a", time.Time{}, nil, []highWaterReport{rep("demo.pg", "dc-a", "v1", tc.at)}, time.Time{}, now)
			if !maps.Equal(got, tc.want) {
				t.Fatalf("highWaterMirrorDecision = %v, want %v", got, tc.want)
			}
		})
	}

	// A Lease without an acquireTime does not filter by acquisition, only by age.
	got := highWaterMirrorDecision("dc-a", "dc-a", time.Time{}, nil, []highWaterReport{rep("demo.pg", "dc-a", "v1", acquired.Add(-5*time.Minute))}, time.Time{}, now)
	if !maps.Equal(got, map[string]string{"demo.pg": "v1"}) {
		t.Fatalf("zero acquireTime: got %v", got)
	}
}

func TestMarkerData(t *testing.T) {
	base := map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: ""}

	cases := []struct {
		name        string
		cur         map[string]string
		hw          map[string]string
		want        map[string]string
		wantChanged bool
	}{
		{
			name:        "new marker gets the base and hw keys",
			cur:         nil,
			hw:          map[string]string{"demo.pg": "v1"},
			want:        map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1"},
			wantChanged: true,
		},
		{
			name: "in sync: no change",
			cur:  map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1"},
			hw:   map[string]string{"demo.pg": "v1"},
			want: map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1"},
		},
		{
			name:        "add, update and remove hw keys, keep other keys",
			cur:         map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1", "hw.demo.gone": "g1", "extra": "keep"},
			hw:          map[string]string{"demo.pg": "v2", "demo.new": "n1"},
			want:        map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v2", "hw.demo.new": "n1", "extra": "keep"},
			wantChanged: true,
		},
		{
			name:        "no hw annotations left: drop every hw key",
			cur:         map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1"},
			hw:          nil,
			want:        map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: ""},
			wantChanged: true,
		},
		{
			name:        "base change only: hw keys untouched",
			cur:         map[string]string{MarkerKeyActiveDC: "dc-b", MarkerKeyRenew: "2026-12-29T10:00:00Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1"},
			hw:          map[string]string{"demo.pg": "v1"},
			want:        map[string]string{MarkerKeyActiveDC: "dc-a", MarkerKeyRenew: "2026-12-29T10:00:05Z", MarkerKeyQuiesce: "", "hw.demo.pg": "v1"},
			wantChanged: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var before map[string]string
			if tc.cur != nil {
				before = maps.Clone(tc.cur)
			}
			got, changed := markerData(tc.cur, base, tc.hw)
			if !maps.Equal(got, tc.want) || changed != tc.wantChanged {
				t.Fatalf("markerData = (%v, %v), want (%v, %v)", got, changed, tc.want, tc.wantChanged)
			}
			if !maps.Equal(tc.cur, before) {
				t.Fatalf("markerData mutated its input: %v", tc.cur)
			}
		})
	}
}
