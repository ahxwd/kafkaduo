// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"errors"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
)

func TestACLNormalizeAndMatrix(t *testing.T) {
	if got := NormalizePrincipal("alice"); got != "User:alice" {
		t.Errorf("NormalizePrincipal(alice) = %q", got)
	}
	if got := NormalizePrincipal("User:bob"); got != "User:bob" {
		t.Errorf("NormalizePrincipal(User:bob) = %q", got)
	}
	if got := NormalizePrincipal("*"); got != "*" {
		t.Errorf("NormalizePrincipal(*) = %q", got)
	}
	if got := NormalizeACLHost(""); got != "*" {
		t.Errorf("NormalizeACLHost(\"\") = %q", got)
	}
	if _, ok := ParseACLOperation("read"); !ok {
		t.Error("ParseACLOperation(read) failed")
	}
	if _, ok := ParseACLOperation("no-such-op"); ok {
		t.Error("ParseACLOperation should reject unknown operation")
	}

	bindings := []ACLBinding{
		{Principal: "User:alice", Host: "*", ResourceType: ACLResourceTopic, ResourceName: "orders", Pattern: ACLPatternLiteral, Operation: "read", Permission: ACLPermissionAllow},
		{Principal: "User:alice", Host: "*", ResourceType: ACLResourceTopic, ResourceName: "orders", Pattern: ACLPatternLiteral, Operation: "write", Permission: ACLPermissionAllow},
		{Principal: "User:alice", Host: "10.0.0.1", ResourceType: ACLResourceTopic, ResourceName: "orders", Pattern: ACLPatternLiteral, Operation: "delete", Permission: ACLPermissionDeny},
		{Principal: "User:bob", Host: "*", ResourceType: ACLResourceGroup, ResourceName: "g1", Pattern: ACLPatternPrefixed, Operation: "all", Permission: ACLPermissionAllow},
	}
	rows := BuildACLMatrix(bindings)
	if len(rows) != 3 {
		t.Fatalf("matrix rows = %d, want 3: %+v", len(rows), rows)
	}
	if !rows[0].Allow["read"] || !rows[0].Allow["write"] {
		t.Errorf("alice allow row = %+v", rows[0])
	}
	if rows[1].Allow["delete"] || !rows[1].Deny["delete"] {
		t.Errorf("alice deny row = %+v", rows[1])
	}
	if !rows[2].Allow["all"] || rows[2].ResourceType != ACLResourceGroup {
		t.Errorf("bob row = %+v", rows[2])
	}

	// Validation helpers.
	if err := validateACLRequest(ACLRequest{Principal: "", ResourceType: ACLResourceTopic, ResourceName: "orders"}); err == nil {
		t.Error("empty principal should fail validation")
	}
	if err := validateACLRequest(ACLRequest{Principal: "alice", ResourceType: ACLResourceTopic, ResourceName: ""}); err == nil {
		t.Error("topic without name should fail validation")
	}
	if err := validateACLRequest(ACLRequest{Principal: "alice", ResourceType: ACLResourceCluster}); err != nil {
		t.Errorf("cluster without name should validate: %v", err)
	}
}

func TestACLCreateListDeleteWithKfake(t *testing.T) {
	cluster := kfake.MustCluster(
		kfake.EnableACLs(),
		kfake.Superuser("PLAIN", "admin", "pass"),
		kfake.SeedTopics(1, "acl-topic"),
	)
	defer cluster.Close()
	ctx := testCtx(t)
	p := plainProfile(cluster.ListenAddrs())
	p.SecurityProtocol = SecuritySASLPlaintext
	p.SASLMechanism = SASLPlain
	p.SASLUsername = "admin"
	p.SASLPassword = "pass"

	req := ACLRequest{
		Principal:    "alice",
		Host:         "*",
		ResourceType: ACLResourceTopic,
		ResourceName: "acl-topic",
		Pattern:      ACLPatternLiteral,
		Permission:   ACLPermissionAllow,
		Operations:   []string{"read", "write", "describe"},
	}
	n, err := CreateACLs(ctx, p, req)
	if err != nil {
		t.Fatalf("CreateACLs: %v", err)
	}
	if n != 3 {
		t.Errorf("created = %d, want 3", n)
	}

	bindings, err := ListACLs(ctx, p, ACLFilter{Principal: "alice"})
	if err != nil {
		t.Fatalf("ListACLs: %v", err)
	}
	if len(bindings) < 3 {
		t.Fatalf("ListACLs returned %d bindings, want >=3: %+v", len(bindings), bindings)
	}
	seen := map[string]bool{}
	for _, b := range bindings {
		if b.Principal != "User:alice" || b.ResourceName != "acl-topic" || b.Permission != ACLPermissionAllow {
			t.Errorf("unexpected binding: %+v", b)
		}
		seen[b.Operation] = true
	}
	for _, op := range []string{"read", "write", "describe"} {
		if !seen[op] {
			t.Errorf("missing operation %q in %+v", op, bindings)
		}
	}

	del := req
	n, err = DeleteACLs(ctx, p, del)
	if err != nil {
		t.Fatalf("DeleteACLs: %v", err)
	}
	if n < 3 {
		t.Errorf("deleted = %d, want >=3", n)
	}
	after, err := ListACLs(ctx, p, ACLFilter{Principal: "alice"})
	if err != nil {
		t.Fatalf("ListACLs after delete: %v", err)
	}
	for _, b := range after {
		if b.Principal == "User:alice" && b.ResourceName == "acl-topic" {
			t.Errorf("binding survived delete: %+v", b)
		}
	}
}

func TestACLReadOnlyGuard(t *testing.T) {
	ctx := testCtx(t)
	p := plainProfile([]string{"127.0.0.1:1"})
	p.ReadOnly = true
	req := ACLRequest{
		Principal:    "alice",
		Host:         "*",
		ResourceType: ACLResourceTopic,
		ResourceName: "orders",
		Pattern:      ACLPatternLiteral,
		Permission:   ACLPermissionAllow,
		Operations:   []string{"read"},
	}
	if _, err := CreateACLs(ctx, p, req); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only CreateACLs error = %v, want ErrReadOnly", err)
	}
	if _, err := DeleteACLs(ctx, p, req); !errors.Is(err, ErrReadOnly) {
		t.Errorf("read-only DeleteACLs error = %v, want ErrReadOnly", err)
	}
}
