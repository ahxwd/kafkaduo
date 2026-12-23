// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// ControllerChange is emitted whenever a refresh observes that a cluster's
// controller broker changed. The UI shell watches it and writes a short entry
// into the notification center. Seq makes every event distinct for signal
// equality and for watchers comparing consecutive values.
type ControllerChange struct {
	Seq         int
	ProfileID   string
	ProfileName string
	Old         int32
	New         int32
	At          time.Time
}

// noteController feeds an observed controller ID into one profile's change
// tracking. The first observation only records a baseline, so connecting or
// the first refresh never produces a false "controller changed" notice. Later
// observations with a different controller update the baseline and publish a
// ControllerChange event.
func (s *AppState) noteController(rt *ProfileRuntime, profileID, profileName string, controller int32) {
	if s == nil || rt == nil || controller < 0 {
		return
	}
	if !rt.hasController {
		rt.hasController = true
		rt.lastController = controller
		return
	}
	if rt.lastController == controller {
		return
	}
	old := rt.lastController
	rt.lastController = controller
	if s.ControllerChange == nil {
		return
	}
	s.controllerSeq++
	ev := ControllerChange{
		Seq: s.controllerSeq, ProfileID: profileID, ProfileName: profileName,
		Old: old, New: controller, At: time.Now(),
	}
	s.ControllerChange.Set(ev)
	s.Debugf("health", tr("Controller 变更：%s Broker %d → Broker %d"), profileName, old, controller)
}

// controllerFromBrokers extracts the controller ID from a broker listing.
func controllerFromBrokers(brokers []kafka.BrokerInfo) (int32, bool) {
	for _, b := range brokers {
		if b.IsController {
			return b.ID, true
		}
	}
	return 0, false
}

// TopicHealthFilterFor returns the topic health filter signal of one profile
// runtime, used by the overview diagnostic strip, the Topics card filter and
// the sidebar Topics badge so they always share the same filter per cluster.
func (s *AppState) TopicHealthFilterFor(profileID string) *ui.Signal[string] {
	return s.Runtime(profileID).TopicHealthFilter
}
