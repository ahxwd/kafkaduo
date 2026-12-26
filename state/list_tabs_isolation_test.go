// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"testing"

	"mygo-kafkatool/kafka"
)

// TestResourceListTabsBoundToExplicitProfile verifies the all-Topics /
// all-groups list tabs and the row-jump helpers always bind to their explicit
// profile even while another connection is active, and never duplicate tabs
// or leak data across same-named cluster resources.
func TestResourceListTabsBoundToExplicitProfile(t *testing.T) {
	a := v016Profile("list-a", "集群甲")
	b := v016Profile("list-b", "集群乙")
	st, _ := newV016State(t, a, b)
	st.setConnState(a.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	st.setConnState(b.ID, ConnState{Status: StatusConnected, Message: "已连接", Brokers: 1, Topics: 1})
	rta := st.Runtime(a.ID)
	rta.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 1}})
	rta.TopicsLoaded.Set(true)
	rta.Groups.Groups.Set([]kafka.GroupSummary{{Group: "shared-group", State: "Stable"}})
	rta.Groups.GroupsProfile.Set(a.ID)
	rta.Groups.Loaded.Set(true)
	rtb := st.Runtime(b.ID)
	rtb.Topics.Set([]kafka.TopicSummary{{Name: "orders", PartitionCount: 2}})
	rtb.TopicsLoaded.Set(true)
	rtb.Groups.Groups.Set([]kafka.GroupSummary{{Group: "shared-group", State: "Empty"}})
	rtb.Groups.GroupsProfile.Set(b.ID)
	rtb.Groups.Loaded.Set(true)
	st.TopicDataFor("topic:"+a.ID+":orders", "orders").Fetched.Set(true)
	st.TopicDataFor("topic:"+b.ID+":orders", "orders").Fetched.Set(true)

	// B is active; opening A's lists must target A and activate A.
	st.SetActiveProfile(nil, b.ID)
	st.OpenTopicsListFor(nil, a.ID)
	if st.ActiveProfileID.Peek() != a.ID {
		t.Fatalf("active profile = %q, want A after opening A's Topics list", st.ActiveProfileID.Peek())
	}
	if id, ok := tabIDOfKind(st, TabTopicsList, a.ID); !ok || id != "topics-list:"+a.ID {
		t.Fatalf("A topics list tab = %q ok=%v", id, ok)
	}
	if _, ok := tabIDOfKind(st, TabTopicsList, b.ID); ok {
		t.Fatal("opening A's Topics list created a tab for B")
	}
	// Opening the same list again reuses the singleton tab.
	st.OpenTopicsListFor(nil, a.ID)
	if n := countTabsOfKind(st, TabTopicsList, a.ID); n != 1 {
		t.Fatalf("A topics list tabs = %d, want 1", n)
	}

	// Switch to B and open B's Topics list: each profile owns its own tab.
	st.SetActiveProfile(nil, b.ID)
	st.OpenTopicsListFor(nil, b.ID)
	if n := countTabsOfKind(st, TabTopicsList, b.ID); n != 1 {
		t.Fatalf("B topics list tabs = %d, want 1", n)
	}
	if n := countTabsOfKind(st, TabTopicsList, a.ID); n != 1 {
		t.Fatalf("A topics list tab changed after opening B's: %d", n)
	}

	// Row-jump helper: opening topic "orders" for A while B is active must
	// create the Topic tab under A (same-named Topic in B untouched).
	st.OpenTopicTabFor(nil, a.ID, "orders")
	tab, ok := st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != TabTopic || tab.Topic != "orders" || tab.ProfileID != a.ID {
		t.Fatalf("topic tab after explicit open = %+v ok=%v", tab, ok)
	}
	if st.ActiveProfileID.Peek() != a.ID {
		t.Fatalf("active profile = %q, want A after topic row jump", st.ActiveProfileID.Peek())
	}
	if n := countTabsOfKind(st, TabTopic, b.ID); n != 0 {
		t.Fatalf("topic tab leaked to B: %d", n)
	}

	// Groups list + groups detail singleton each bind to their own profile.
	st.SetActiveProfile(nil, b.ID)
	st.OpenGroupsListFor(nil, a.ID)
	if st.ActiveProfileID.Peek() != a.ID {
		t.Fatalf("active profile = %q, want A after opening A's groups list", st.ActiveProfileID.Peek())
	}
	if id, ok := tabIDOfKind(st, TabGroupsList, a.ID); !ok || id != "groups-list:"+a.ID {
		t.Fatalf("A groups list tab = %q ok=%v", id, ok)
	}
	st.SetActiveProfile(nil, b.ID)
	st.OpenGroupsTabFor(nil, a.ID)
	tab, ok = st.TabByID(st.ActiveTabID.Peek())
	if !ok || tab.Kind != TabGroups || tab.ProfileID != a.ID || tab.ID != "groups:"+a.ID {
		t.Fatalf("groups tab after explicit open = %+v ok=%v", tab, ok)
	}
	if st.ActiveProfileID.Peek() != a.ID {
		t.Fatalf("active profile = %q, want A after groups jump", st.ActiveProfileID.Peek())
	}
	if n := countTabsOfKind(st, TabGroups, b.ID); n != 0 {
		t.Fatalf("groups detail tab leaked to B: %d", n)
	}

	// Overview / ACL / ksqlDB navigation helpers also bind explicitly to the
	// source profile and switch active connection before opening the tab.
	rta.ACL.Loaded.Set(true)
	st.SetActiveProfile(nil, b.ID)
	st.OpenBrokersTabFor(nil, a.ID)
	if st.ActiveProfileID.Peek() != a.ID || st.ActiveTabID.Peek() != "brokers:"+a.ID {
		t.Fatalf("overview explicit open active=%q tab=%q", st.ActiveProfileID.Peek(), st.ActiveTabID.Peek())
	}
	st.SetActiveProfile(nil, b.ID)
	st.OpenACLTabFor(nil, a.ID)
	if st.ActiveProfileID.Peek() != a.ID || st.ActiveTabID.Peek() != "acl:"+a.ID {
		t.Fatalf("ACL explicit open active=%q tab=%q", st.ActiveProfileID.Peek(), st.ActiveTabID.Peek())
	}
	st.SetActiveProfile(nil, b.ID)
	st.OpenKSQLDBTabFor(nil, a.ID)
	if st.ActiveProfileID.Peek() != a.ID || st.ActiveTabID.Peek() != "ksqldb:"+a.ID {
		t.Fatalf("ksqlDB explicit open active=%q tab=%q", st.ActiveProfileID.Peek(), st.ActiveTabID.Peek())
	}
	if n := countTabsOfKind(st, TabBrokers, b.ID) + countTabsOfKind(st, TabACL, b.ID) + countTabsOfKind(st, TabKSQLDB, b.ID); n != 0 {
		t.Fatalf("profile-specific tabs leaked to B: %d", n)
	}
	// The other cluster's runtime data is untouched by all these tab jumps.
	if got := st.Runtime(b.ID).Topics.Peek(); len(got) != 1 || got[0].PartitionCount != 2 {
		t.Errorf("B topics changed: %+v", got)
	}
	if got := st.Runtime(b.ID).Groups.Groups.Peek(); len(got) != 1 || got[0].State != "Empty" {
		t.Errorf("B groups changed: %+v", got)
	}
}

func countTabsOfKind(st *AppState, kind, profileID string) int {
	n := 0
	for _, t := range st.Tabs.Peek() {
		if t.Kind == kind && t.ProfileID == profileID {
			n++
		}
	}
	return n
}

func tabIDOfKind(st *AppState, kind, profileID string) (string, bool) {
	for _, t := range st.Tabs.Peek() {
		if t.Kind == kind && t.ProfileID == profileID {
			return t.ID, true
		}
	}
	return "", false
}
