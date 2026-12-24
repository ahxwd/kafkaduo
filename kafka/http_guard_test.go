// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestKSQLDBClientRefusesCrossOriginRedirect(t *testing.T) {
	leaked := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaked = true
		_, _ = w.Write([]byte(`{}`))
	}))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/info", http.StatusFound)
	}))
	defer origin.Close()

	client, err := NewKSQLDBClient(KSQLDBConfig{URL: origin.URL, Username: "u", Password: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Info(context.Background()); err == nil {
		t.Fatal("expected cross-origin redirect to be rejected")
	}
	if leaked {
		t.Fatal("redirect target received the authenticated request")
	}
}

func TestValidateKSQLDBURLRejectsUserInfo(t *testing.T) {
	if err := ValidateKSQLDBURL("http://user:pass@localhost:8088"); err == nil {
		t.Fatal("expected URL with embedded credentials to be rejected")
	}
}
