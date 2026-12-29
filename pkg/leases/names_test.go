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

package leases

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

func TestPrimaryLeaseNames(t *testing.T) {
	if got := GlobalScope.PrimaryLeaseName(); got != "primary-dc" {
		t.Fatalf("global lease name = %q, want primary-dc", got)
	}
	if got := GroupScope("orders").PrimaryLeaseName(); got != "primary-dc-orders" {
		t.Fatalf("group lease name = %q, want primary-dc-orders", got)
	}
	if got := HealthLeaseName("dc-a"); got != "dc-health-dc-a" {
		t.Fatalf("health lease name = %q, want dc-health-dc-a", got)
	}
}

func TestScopeRoundTrip(t *testing.T) {
	for _, s := range []Scope{GlobalScope, GroupScope("orders")} {
		got, ok := ScopeFromPrimaryLeaseName(s.PrimaryLeaseName())
		if !ok || got != s {
			t.Fatalf("round trip of %v failed: got %v ok=%v", s, got, ok)
		}
	}
	if IsPrimaryLeaseName(HealthLeaseName("dc-a")) {
		t.Fatalf("a health lease must not be classified as a primary lease")
	}
}

func TestMemberDCs(t *testing.T) {
	v := FormatMemberDCs([]string{"dc-b", "dc-a", "dc-a", " "})
	if v != "dc-a,dc-b" {
		t.Fatalf("FormatMemberDCs = %q, want dc-a,dc-b (sorted, deduped)", v)
	}
	if !ContainsMember(v, "dc-a") || ContainsMember(v, "dc-c") {
		t.Fatalf("ContainsMember wrong for %q", v)
	}
}

func TestHighWaterKey(t *testing.T) {
	hashOf := func(ns, name string) string {
		sum := sha256.Sum256([]byte(ns + "/" + name))
		return "h-" + hex.EncodeToString(sum[:])[:16]
	}
	// "<ns>.<name>" of exactly 63 characters: 31 + 1 + 31.
	ns63, name63 := strings.Repeat("a", 31), strings.Repeat("b", 31)
	// One character longer: 64.
	ns64, name64 := strings.Repeat("a", 31), strings.Repeat("b", 32)
	cases := []struct {
		name     string
		ns, db   string
		want     string
		wantHash bool
	}{
		{"short name keeps ns.name", "demo", "pg-rel", "demo.pg-rel", false},
		{"exactly 63 characters keeps ns.name", ns63, name63, ns63 + "." + name63, false},
		{"64 characters falls back to the hash", ns64, name64, hashOf(ns64, name64), true},
		{"very long name falls back to the hash", "demo", strings.Repeat("x", 200), hashOf("demo", strings.Repeat("x", 200)), true},
		{"an invalid name part falls back to the hash", "demo", "-bad-", hashOf("demo", "-bad-"), true},
		{"empty name falls back to the hash", "demo", "", hashOf("demo", ""), true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := HighWaterKey(tc.ns, tc.db)
			if got != tc.want {
				t.Fatalf("HighWaterKey(%q, %q) = %q, want %q", tc.ns, tc.db, got, tc.want)
			}
			if tc.wantHash && (len(got) != len("h-")+16 || !strings.HasPrefix(got, "h-")) {
				t.Fatalf("hash key %q must be h- plus 16 hex characters", got)
			}
			if len(got) > 63 {
				t.Fatalf("key %q is longer than 63 characters", got)
			}
		})
	}
	if got := HighWaterAnnotation("demo", "pg-rel"); got != "hw.dr.kubedb.com/demo.pg-rel" {
		t.Fatalf("HighWaterAnnotation = %q", got)
	}
	if got := HighWaterMarkerKey("demo.pg-rel"); got != "hw.demo.pg-rel" {
		t.Fatalf("HighWaterMarkerKey = %q", got)
	}
	// A known vector, so the coordinator and the operator can check their copies.
	if got := HighWaterKey("demo", strings.Repeat("x", 63)); got != "h-aa9dbefdce824239" {
		t.Fatalf("hash fallback = %q, want the fixed vector h-aa9dbefdce824239", got)
	}
}

func TestHighWaterAnnotations(t *testing.T) {
	got := HighWaterAnnotations(map[string]string{
		"hw.dr.kubedb.com/demo.pg":    `{"db":"demo/pg"}`,
		"hw.dr.kubedb.com/":           "ignored, empty key",
		AnnMemberDCs:                  "dc-a,dc-b",
		"other.dr.kubedb.com/demo.pg": "ignored",
	})
	if len(got) != 1 || got["demo.pg"] != `{"db":"demo/pg"}` {
		t.Fatalf("HighWaterAnnotations = %v", got)
	}
	if HighWaterAnnotations(map[string]string{AnnMemberDCs: "dc-a"}) != nil {
		t.Fatalf("no high-water annotations must yield nil")
	}
}
