// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"strings"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// ConnectivityReportFor returns the last persisted connectivity test report
// of one profile, if any.
func (s *AppState) ConnectivityReportFor(profileID string) (kafka.ConnectivityReport, bool) {
	if s == nil || strings.TrimSpace(profileID) == "" {
		return kafka.ConnectivityReport{}, false
	}
	prefs := s.Prefs.Peek()
	rep, ok := prefs.ConnectivityReports[profileID]
	if !ok {
		return kafka.ConnectivityReport{}, false
	}
	return rep, true
}

// SaveConnectivityReport persists the latest connectivity test result of one
// profile so its single-line summary survives closing the dialog.
func (s *AppState) SaveConnectivityReport(c *ui.Context, profileID string, rep kafka.ConnectivityReport) {
	if s == nil || strings.TrimSpace(profileID) == "" || s.Store == nil {
		return
	}
	prefs := s.Prefs.Peek()
	if prefs.ConnectivityReports == nil {
		prefs.ConnectivityReports = map[string]kafka.ConnectivityReport{}
	}
	prefs.ConnectivityReports[profileID] = rep
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}

// ForgetConnectivityReport removes a deleted profile's persisted check.
func (s *AppState) ForgetConnectivityReport(c *ui.Context, profileID string) {
	if s == nil || strings.TrimSpace(profileID) == "" || s.Store == nil {
		return
	}
	prefs := s.Prefs.Peek()
	if len(prefs.ConnectivityReports) == 0 {
		return
	}
	if _, ok := prefs.ConnectivityReports[profileID]; !ok {
		return
	}
	delete(prefs.ConnectivityReports, profileID)
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}
