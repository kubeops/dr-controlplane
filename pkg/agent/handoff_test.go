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

import "testing"

func TestDesiredContend(t *testing.T) {
	cases := []struct {
		name           string
		isMember       bool
		handoffTo      string
		holder         string
		dc             string
		targetIsMember bool
		ready          bool
		overrideHold   string
		standbyHold    bool
		followDC       string
		followIsMember bool
		want           bool
	}{
		{"arbiter or witness never contends", false, "", "dc-a", "dc-c", false, true, "", false, "", false, false},
		{"member contends normally", true, "", "dc-a", "dc-b", false, true, "", false, "", false, true},
		{"member is the handoff target, contends eagerly", true, "dc-b", "dc-a", "dc-b", true, true, "", false, "", false, true},
		{"non-holder member pauses during handoff to another member", true, "dc-a", "dc-b", "dc-c", true, true, "", false, "", false, false},
		{"current holder releases during handoff to another member", true, "dc-a", "dc-b", "dc-b", true, true, "", false, "", false, false},
		{"handoff complete, target holds, resume normal", true, "dc-a", "dc-a", "dc-b", true, true, "", false, "", false, true},
		{"non member ignores handoff entirely", false, "dc-c", "", "dc-c", true, true, "", false, "", false, false},
		{"member ignores handoff to a non-member target (no no-primary deadlock)", true, "dc-z", "dc-a", "dc-a", false, true, "", false, "", false, true},
		{"break glass: pinned DC keeps contending (holds/renews)", true, "", "dc-a", "dc-a", false, true, "dc-a", false, "", false, true},
		{"break glass: non-pinned member defers unconditionally", true, "", "dc-a", "dc-b", false, true, "dc-a", false, "", false, false},
		{"break glass: arbiter/witness still never contends", false, "", "dc-a", "dc-c", false, true, "dc-a", false, "", false, false},
		{"break glass overrides an in progress handoff to another member", true, "dc-b", "dc-a", "dc-b", true, true, "dc-a", false, "", false, false},
		{"break glass overrides a handoff whose target is the pinned DC itself", true, "dc-a", "dc-b", "dc-a", true, true, "dc-a", false, "", false, true},
		{"standby-hold: held member (not the holder) never contends even with an otherwise clean Lease", true, "", "dc-a", "dc-b", false, true, "", true, "", false, false},
		{"standby-hold: held member (not the holder) never contends even as the handoff target", true, "dc-b", "dc-a", "dc-b", true, true, "", true, "", false, false},
		{"standby-hold: ignored on the current holder, keeps contending/renewing (A45 correction)", true, "", "dc-a", "dc-a", false, true, "", true, "", false, true},
		{"standby-hold: arbiter/witness still never contends", false, "", "dc-a", "dc-c", false, true, "", true, "", false, false},
		{"standby-hold ignored on the current holder even when break glass also pins it to itself (A45)", true, "", "dc-a", "dc-a", false, true, "dc-a", true, "", false, true},
		{"standby-hold beats break glass on a non-holder DC (conflict, fail safe to standby)", true, "", "dc-b", "dc-a", false, true, "dc-a", true, "", false, false},
		{"standby-hold ignored on the current holder does not break an in progress handoff away from it", true, "dc-b", "dc-a", "dc-a", true, true, "", true, "", false, false},
		{"follow-dc: non-holder member other than the named DC defers", true, "", "dc-a", "dc-c", false, true, "", false, "dc-b", true, false},
		{"follow-dc: named DC contends (acquires the expired Lease)", true, "", "dc-a", "dc-b", false, true, "", false, "dc-b", true, true},
		{"follow-dc: current holder keeps renewing, never forced out", true, "", "dc-a", "dc-a", false, true, "", false, "dc-b", true, true},
		{"follow-dc: named DC still pauses for a handoff to another member", true, "dc-c", "dc-a", "dc-b", true, true, "", false, "dc-b", true, false},
		{"follow-dc: explicit handoff target contends even when not the followed DC", true, "dc-c", "dc-a", "dc-c", true, true, "", false, "dc-b", true, true},
		{"follow-dc: non-member value is ignored (no no-primary deadlock)", true, "", "dc-a", "dc-c", false, true, "", false, "dc-z", false, true},
		{"follow-dc: break glass pin still wins", true, "", "dc-a", "dc-c", false, true, "dc-c", false, "dc-b", true, true},
		{"follow-dc: standby-hold still wins on a non-holder", true, "", "dc-a", "dc-b", false, true, "", true, "dc-b", true, false},
		{"B1b: holder keeps contending while the target has not acknowledged", true, "dc-a", "dc-b", "dc-b", true, false, "", false, "", false, true},
		{"B1b: a non-holder non-target member still pauses for an unacknowledged handoff", true, "dc-a", "dc-b", "dc-c", true, false, "", false, "", false, false},
		{"B1b: the target contends eagerly whether or not its ack has landed", true, "dc-b", "dc-a", "dc-b", true, false, "", false, "", false, true},
		{"B1b: a standby-held target never contends even if acknowledged", true, "dc-b", "dc-a", "dc-b", true, true, "", true, "", false, false},
		{"B1: break glass pinned holder keeps contending through a handoff request", true, "dc-b", "dc-a", "dc-a", true, true, "dc-a", false, "", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := desiredContend(tc.isMember, tc.handoffTo, tc.holder, tc.dc, tc.targetIsMember, tc.ready, tc.overrideHold, tc.standbyHold, tc.followDC, tc.followIsMember); got != tc.want {
				t.Fatalf("desiredContend(member=%v, handoffTo=%q, holder=%q, dc=%q, targetIsMember=%v, ready=%v, overrideHold=%q, standbyHold=%v, followDC=%q, followIsMember=%v) = %v, want %v",
					tc.isMember, tc.handoffTo, tc.holder, tc.dc, tc.targetIsMember, tc.ready, tc.overrideHold, tc.standbyHold, tc.followDC, tc.followIsMember, got, tc.want)
			}
		})
	}
}

func TestShouldReleaseForHandoff(t *testing.T) {
	cases := []struct {
		name                  string
		handoffTo, holder, dc string
		targetIsMember, ready bool
		overrideHold          string
		want                  bool
	}{
		{"holder releases once the target acknowledged", "dc-b", "dc-a", "dc-a", true, true, "", true},
		{"B1b: no release before the target acknowledges (standby-held or agent down)", "dc-b", "dc-a", "dc-a", true, false, "", false},
		{"B1: no release under a break glass pin, even if acknowledged", "dc-b", "dc-a", "dc-a", true, true, "dc-a", false},
		{"non-holder never releases", "dc-b", "dc-c", "dc-a", true, true, "", false},
		{"no handoff, no release", "", "dc-a", "dc-a", true, true, "", false},
		{"handoff to a non-member is ignored", "dc-z", "dc-a", "dc-a", false, true, "", false},
		{"handoff naming the holder itself is a no-op", "dc-a", "dc-a", "dc-a", true, true, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldReleaseForHandoff(tc.handoffTo, tc.holder, tc.dc, tc.targetIsMember, tc.ready, tc.overrideHold); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestHandoffAck(t *testing.T) {
	cases := []struct {
		name                    string
		handoffTo, dc           string
		targetIsMember, standby bool
		overrideHold, current   string
		wantReady               bool
		want                    string
		wantChanged             bool
	}{
		{"target acknowledges", "dc-b", "dc-b", true, false, "", "", true, "dc-b", true},
		{"already acknowledged, no write", "dc-b", "dc-b", true, false, "", "dc-b", true, "dc-b", false},
		{"standby-held target refuses", "dc-b", "dc-b", true, true, "", "", false, "", false},
		{"standby-held target withdraws an earlier ack", "dc-b", "dc-b", true, true, "", "dc-b", false, "", true},
		{"target refuses while break glass pins another DC", "dc-b", "dc-b", true, false, "dc-a", "", false, "", false},
		{"target pinned to itself acknowledges", "dc-b", "dc-b", true, false, "dc-b", "", true, "dc-b", true},
		{"non-member target never acknowledges", "dc-b", "dc-b", false, false, "", "", false, "", false},
		{"not the target: leaves another DC's ack alone", "dc-b", "dc-a", true, false, "", "dc-b", false, "dc-b", false},
		{"no longer the target: withdraws its stale ack", "", "dc-b", false, false, "", "dc-b", false, "", true},
		{"handoff redirected elsewhere: withdraws its stale ack", "dc-c", "dc-b", true, false, "", "dc-b", false, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ready, want, changed := handoffAck(tc.handoffTo, tc.dc, tc.targetIsMember, tc.standby, tc.overrideHold, tc.current)
			if ready != tc.wantReady || want != tc.want || changed != tc.wantChanged {
				t.Fatalf("got (%v, %q, %v), want (%v, %q, %v)", ready, want, changed, tc.wantReady, tc.want, tc.wantChanged)
			}
		})
	}
}

func TestLastNonEmptyHolder(t *testing.T) {
	if got := lastNonEmptyHolder("dc-a", ""); got != "dc-a" {
		t.Fatalf("an unheld Lease must not erase the last holder, got %q", got)
	}
	if got := lastNonEmptyHolder("dc-a", "dc-b"); got != "dc-b" {
		t.Fatalf("a new holder replaces the last one, got %q", got)
	}
	if got := lastNonEmptyHolder("", ""); got != "" {
		t.Fatalf("got %q", got)
	}
}
