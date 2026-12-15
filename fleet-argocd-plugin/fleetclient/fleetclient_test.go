// Copyright 2024 Google LLC
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package fleetclient

import (
	"reflect"
	"strings"
	"testing"
)

const (
	hub   = "nvnm-chain-mainnet-asia-east2-ctl-auto.asia-east2.21722676938"
	ae2   = "nvnm-chain-mainnet-asia-east2-std.asia-east2.21722676938"
	nane2 = "nvnm-chain-mainnet-na-northeast2-std.northamerica-northeast2.21722676938"
	mon   = "nvnm-monitoring-mainnet-asia-east2-std.asia-east2.21722676938"
)

func desired(names ...string) map[string]string {
	m := make(map[string]string, len(names))
	for _, n := range names {
		m[n] = ""
	}
	return m
}

// prune runs one listing where every desired Secret came from ListMemberships.
func prune(g *PruneGuard, managed []string, d map[string]string) []string {
	return g.SecretsToPrune(managed, d, len(d))
}

var allManaged = []string{hub, ae2, nane2, mon}

func TestErrIfUnreachable(t *testing.T) {
	if err := errIfUnreachable("ListMemberships", nil); err != nil {
		t.Fatalf("nil unreachable: got %v, want nil", err)
	}
	if err := errIfUnreachable("ListMemberships", []string{}); err != nil {
		t.Fatalf("empty unreachable: got %v, want nil", err)
	}
	err := errIfUnreachable("ListMemberships", []string{"projects/21722676938/locations/asia-east2"})
	if err == nil || !strings.Contains(err.Error(), "asia-east2") {
		t.Fatalf("unreachable asia-east2: got %v, want error naming the location", err)
	}
}

func TestNewPruneGuardClampsToSafeMinimum(t *testing.T) {
	g := NewPruneGuard(0, 0)
	if g.MinMemberships != 1 || g.GraceCycles != 1 {
		t.Fatalf("got min=%d grace=%d, want 1/1", g.MinMemberships, g.GraceCycles)
	}
}

// Replays the 2026-12-09 20:55:51Z listing: only na-northeast2 returned.
func TestPartialListingBelowMinNeverPrunes(t *testing.T) {
	g := NewPruneGuard(4, 1)
	for i := 0; i < 10; i++ {
		if got := prune(g, allManaged, desired(nane2)); got != nil {
			t.Fatalf("listing %d: got %v, want nothing pruned", i, got)
		}
	}
	if len(g.missing) != 0 {
		t.Fatalf("below-min listings must not advance counters, got %v", g.missing)
	}
}

func TestEmptyListingNeverPrunesWithDefaults(t *testing.T) {
	g := NewPruneGuard(DefaultMinMemberships, DefaultPruneGraceCycles)
	for i := 0; i < 10; i++ {
		if got := prune(g, allManaged, desired()); got != nil {
			t.Fatalf("listing %d: got %v, want nothing pruned", i, got)
		}
	}
}

func TestGraceCyclesDelayPrune(t *testing.T) {
	g := NewPruneGuard(1, 3)
	listing := desired(hub, nane2, mon)
	for i := 1; i <= 2; i++ {
		if got := prune(g, allManaged, listing); got != nil {
			t.Fatalf("listing %d: got %v, want nothing pruned yet", i, got)
		}
	}
	if got := prune(g, allManaged, listing); !reflect.DeepEqual(got, []string{ae2}) {
		t.Fatalf("listing 3: got %v, want [%s]", got, ae2)
	}
}

func TestReappearanceResetsCounter(t *testing.T) {
	g := NewPruneGuard(1, 3)
	without := desired(hub, nane2, mon)
	full := desired(hub, ae2, nane2, mon)
	prune(g, allManaged, without)
	prune(g, allManaged, without)
	prune(g, allManaged, full)
	if _, ok := g.missing[ae2]; ok {
		t.Fatalf("counter for %s not reset after reappearing: %v", ae2, g.missing)
	}
	for i := 1; i <= 2; i++ {
		if got := prune(g, allManaged, without); got != nil {
			t.Fatalf("listing %d after reset: got %v, want nothing pruned", i, got)
		}
	}
}

func TestBelowMinListingDoesNotResetOrAdvance(t *testing.T) {
	g := NewPruneGuard(2, 3)
	without := desired(hub, nane2, mon)
	prune(g, allManaged, without)
	prune(g, allManaged, desired(nane2))
	if g.missing[ae2] != 1 {
		t.Fatalf("below-min listing changed counter: got %d, want 1", g.missing[ae2])
	}
}

// Copilot review on PR #2: min 2, grace 3, listings {b,c} {b,c} {a} {b,c}.
// a is present in the below-min listing, so its streak restarts and it must
// not be pruned on the fourth listing.
func TestBelowMinListingResetsPresentMembers(t *testing.T) {
	g := NewPruneGuard(2, 3)
	managed := []string{hub, ae2, nane2}
	without := desired(hub, nane2)
	prune(g, managed, without)
	prune(g, managed, without)
	if got := prune(g, managed, desired(ae2)); got != nil {
		t.Fatalf("below-min listing: got %v, want nothing pruned", got)
	}
	if _, ok := g.missing[ae2]; ok {
		t.Fatalf("below-min listing containing %s did not reset its counter: %v", ae2, g.missing)
	}
	if got := prune(g, managed, without); got != nil {
		t.Fatalf("first absence after reappearing: got %v, want nothing pruned", got)
	}
	if g.missing[ae2] != 1 {
		t.Fatalf("counter after reappearing: got %d, want 1", g.missing[ae2])
	}
}

// Copilot review on PR #2 (685cede): absent, absent, present with a failed
// Kubernetes apply, absent. Observe runs before the apply, so the present
// listing still restarts the streak and the fourth listing does not prune.
func TestObserveSurvivesFailedReconcile(t *testing.T) {
	g := NewPruneGuard(1, 3)
	without := desired(hub, nane2, mon)
	prune(g, allManaged, without)
	prune(g, allManaged, without)
	// Listing 3: ae2 present; reconcileClusterSecrets observes, then applySecrets fails.
	g.Observe(desired(hub, ae2, nane2, mon))
	if got := prune(g, allManaged, without); got != nil {
		t.Fatalf("first absence after a failed reconcile: got %v, want nothing pruned", got)
	}
	if g.missing[ae2] != 1 {
		t.Fatalf("counter after reappearing: got %d, want 1", g.missing[ae2])
	}
}

// Copilot review on PR #2 (685cede): one listed membership plus two
// binding-only memberships must not satisfy MIN_MEMBERSHIPS=3.
func TestBindingOnlyMembershipsDoNotSatisfyMin(t *testing.T) {
	g := NewPruneGuard(3, 1)
	withBindingOnly := desired(hub, nane2, mon)
	for i := 0; i < 5; i++ {
		if got := g.SecretsToPrune(allManaged, withBindingOnly, 1); got != nil {
			t.Fatalf("listing %d: got %v, want nothing pruned", i, got)
		}
	}
	if len(g.missing) != 0 {
		t.Fatalf("below-min listings must not advance counters, got %v", g.missing)
	}
	if got := g.SecretsToPrune(allManaged, withBindingOnly, 3); !reflect.DeepEqual(got, []string{ae2}) {
		t.Fatalf("full listing: got %v, want [%s]", got, ae2)
	}
}

func TestForgetAndOutOfBandDeletionClearCounters(t *testing.T) {
	g := NewPruneGuard(1, 1)
	without := desired(hub, nane2, mon)
	if got := prune(g, allManaged, without); !reflect.DeepEqual(got, []string{ae2}) {
		t.Fatalf("got %v, want [%s]", got, ae2)
	}
	g.Forget(ae2)
	if _, ok := g.missing[ae2]; ok {
		t.Fatalf("Forget left a counter: %v", g.missing)
	}
	g2 := NewPruneGuard(1, 3)
	prune(g2, allManaged, without)
	prune(g2, []string{hub, nane2, mon}, without)
	if len(g2.missing) != 0 {
		t.Fatalf("Secret gone from managed set kept a counter: %v", g2.missing)
	}
}

func TestDecommissionedMembershipIsPruned(t *testing.T) {
	g := NewPruneGuard(3, 2)
	listing := desired(hub, nane2, mon)
	prune(g, allManaged, listing)
	got := prune(g, allManaged, listing)
	if !reflect.DeepEqual(got, []string{ae2}) {
		t.Fatalf("got %v, want [%s]", got, ae2)
	}
}
