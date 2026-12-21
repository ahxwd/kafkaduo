// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// ACL resource types.
const (
	ACLResourceTopic       = "topic"
	ACLResourceGroup       = "group"
	ACLResourceCluster     = "cluster"
	ACLResourceTxnID       = "transactional_id"
	ACLResourceDelegation  = "delegation_token"
	ACLPermissionAllow     = "allow"
	ACLPermissionDeny      = "deny"
	ACLPatternLiteral      = "literal"
	ACLPatternPrefixed     = "prefixed"
	ACLClusterResourceName = "kafka-cluster"
)

// ACLMatrixOperations is the ordered operation set shown as matrix columns.
var ACLMatrixOperations = []string{
	"read", "write", "describe", "create", "delete", "alter",
	"describe_configs", "alter_configs", "all",
}

// ACLBinding is one Kafka ACL entry in a UI-friendly form.
type ACLBinding struct {
	Principal    string `json:"principal"`
	Host         string `json:"host"`
	ResourceType string `json:"resource_type"`
	ResourceName string `json:"resource_name"`
	Pattern      string `json:"pattern"`
	Operation    string `json:"operation"`
	Permission   string `json:"permission"`
}

// ACLFilter narrows the ACL listing. Empty fields match everything.
type ACLFilter struct {
	Principal    string
	ResourceType string
	ResourceName string
}

// ACLRequest describes a batch of ACL entries to create or delete.
type ACLRequest struct {
	Principal    string
	Host         string
	ResourceType string
	ResourceName string
	Pattern      string
	Permission   string
	Operations   []string
}

// ACLMatrixRow groups the operations of one principal/host/resource tuple so
// the UI can render a permission matrix.
type ACLMatrixRow struct {
	Principal    string          `json:"principal"`
	Host         string          `json:"host"`
	ResourceType string          `json:"resource_type"`
	ResourceName string          `json:"resource_name"`
	Pattern      string          `json:"pattern"`
	Allow        map[string]bool `json:"allow"`
	Deny         map[string]bool `json:"deny"`
}

// NormalizePrincipal adds the "User:" prefix expected by Kafka's simple
// authorizer unless the principal already carries a known prefix.
func NormalizePrincipal(principal string) string {
	p := strings.TrimSpace(principal)
	if p == "" || p == "*" {
		return p
	}
	lower := strings.ToLower(p)
	for _, prefix := range []string{"user:", "group:", "role:"} {
		if strings.HasPrefix(lower, prefix) {
			return p
		}
	}
	return "User:" + p
}

// NormalizeACLHost returns the host filter, defaulting to the wildcard "*".
func NormalizeACLHost(host string) string {
	h := strings.TrimSpace(host)
	if h == "" {
		return "*"
	}
	return h
}

func normalizeACLResourceType(t string) string {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "topic", "topics":
		return ACLResourceTopic
	case "group", "groups":
		return ACLResourceGroup
	case "cluster":
		return ACLResourceCluster
	case "transactional_id", "transactional-id", "txn":
		return ACLResourceTxnID
	case "delegation_token", "delegation-token":
		return ACLResourceDelegation
	default:
		return ""
	}
}

func normalizeACLPermission(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "deny":
		return ACLPermissionDeny
	default:
		return ACLPermissionAllow
	}
}

func normalizeACLPattern(v string) string {
	if strings.EqualFold(strings.TrimSpace(v), ACLPatternPrefixed) {
		return ACLPatternPrefixed
	}
	return ACLPatternLiteral
}

var aclOpByString = map[string]kadm.ACLOperation{
	"unknown":          kadm.OpUnknown,
	"any":              kadm.OpAny,
	"all":              kadm.OpAll,
	"read":             kadm.OpRead,
	"write":            kadm.OpWrite,
	"create":           kadm.OpCreate,
	"delete":           kadm.OpDelete,
	"alter":            kadm.OpAlter,
	"describe":         kadm.OpDescribe,
	"cluster_action":   kadm.OpClusterAction,
	"clusteraction":    kadm.OpClusterAction,
	"describe_configs": kadm.OpDescribeConfigs,
	"describeconfigs":  kadm.OpDescribeConfigs,
	"alter_configs":    kadm.OpAlterConfigs,
	"alterconfigs":     kadm.OpAlterConfigs,
	"idempotent_write": kadm.OpIdempotentWrite,
	"idempotentwrite":  kadm.OpIdempotentWrite,
}

// ParseACLOperation maps an operation name to its Kafka enum value.
func ParseACLOperation(op string) (kadm.ACLOperation, bool) {
	v, ok := aclOpByString[strings.ToLower(strings.TrimSpace(op))]
	return v, ok
}

func aclOperationString(op kadm.ACLOperation) string {
	return strings.ToLower(op.String())
}

func aclResourceTypeString(t int8) string {
	switch t {
	case 2:
		return ACLResourceTopic
	case 3:
		return ACLResourceGroup
	case 4:
		return ACLResourceCluster
	case 5:
		return ACLResourceTxnID
	case 6:
		return ACLResourceDelegation
	default:
		return "any"
	}
}

func aclPatternString(p int8) string {
	switch p {
	case 1:
		return "any"
	case 2:
		return "match"
	case 4:
		return ACLPatternPrefixed
	default:
		return ACLPatternLiteral
	}
}

func aclPermissionString(p int8) string {
	switch p {
	case 1:
		return "any"
	case 2:
		return ACLPermissionDeny
	default:
		return ACLPermissionAllow
	}
}

func applyACLResource(b *kadm.ACLBuilder, resourceType, resourceName string) error {
	switch normalizeACLResourceType(resourceType) {
	case "":
		b.AnyResource()
	case ACLResourceTopic:
		b.Topics(resourceName)
	case ACLResourceGroup:
		b.Groups(resourceName)
	case ACLResourceCluster:
		b.Clusters()
	case ACLResourceTxnID:
		b.TransactionalIDs(resourceName)
	case ACLResourceDelegation:
		b.DelegationTokens(resourceName)
	default:
		return fmt.Errorf("不支持的 ACL 资源类型：%s", resourceType)
	}
	return nil
}

func aclOperations(ops []string, allowAny bool) ([]kadm.ACLOperation, error) {
	var out []kadm.ACLOperation
	for _, raw := range ops {
		op, ok := ParseACLOperation(raw)
		if !ok {
			return nil, fmt.Errorf("不支持的 ACL 操作：%s", raw)
		}
		if !allowAny && (op == kadm.OpAny || op == kadm.OpUnknown) {
			return nil, fmt.Errorf("ACL 操作 %s 不能用于该请求", raw)
		}
		out = append(out, op)
	}
	if len(out) == 0 {
		return nil, errors.New("请至少选择一个 ACL 操作")
	}
	return out, nil
}

// ListACLs returns every ACL entry matching filter.
func ListACLs(ctx context.Context, p ClusterProfile, filter ACLFilter) ([]ACLBinding, error) {
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, errors.New(problems[0])
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)

	b := kadm.NewACLs().Operations(kadm.OpAny)
	if err := applyACLResource(b, filter.ResourceType, strings.TrimSpace(filter.ResourceName)); err != nil {
		return nil, err
	}
	principal := NormalizePrincipal(filter.Principal)
	if principal != "" {
		b.Allow(principal).AllowHosts()
		b.Deny(principal).DenyHosts()
	} else {
		b.Allow().AllowHosts()
		b.Deny().DenyHosts()
	}
	results, err := adm.DescribeACLs(cctx, b)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	var out []ACLBinding
	for _, r := range results {
		if r.Err != nil {
			return nil, errors.New(FriendlyError(r.Err))
		}
		for _, d := range r.Described {
			name := d.Name
			if name == "" && d.Type == 4 {
				name = ACLClusterResourceName
			}
			out = append(out, ACLBinding{
				Principal:    d.Principal,
				Host:         d.Host,
				ResourceType: aclResourceTypeString(int8(d.Type)),
				ResourceName: name,
				Pattern:      aclPatternString(int8(d.Pattern)),
				Operation:    aclOperationString(d.Operation),
				Permission:   aclPermissionString(int8(d.Permission)),
			})
		}
	}
	SortACLBindings(out)
	debugf("acl", "ListACLs principal=%q resource=%q/%q ok=%d", filter.Principal, filter.ResourceType, filter.ResourceName, len(out))
	return out, nil
}

// SortACLBindings orders bindings deterministically for display.
func SortACLBindings(list []ACLBinding) {
	sort.SliceStable(list, func(i, j int) bool {
		a, b := list[i], list[j]
		if a.Principal != b.Principal {
			return a.Principal < b.Principal
		}
		if a.ResourceType != b.ResourceType {
			return a.ResourceType < b.ResourceType
		}
		if a.ResourceName != b.ResourceName {
			return a.ResourceName < b.ResourceName
		}
		if a.Pattern != b.Pattern {
			return a.Pattern < b.Pattern
		}
		if a.Host != b.Host {
			return a.Host < b.Host
		}
		if a.Permission != b.Permission {
			return a.Permission < b.Permission
		}
		return a.Operation < b.Operation
	})
}

// BuildACLMatrix folds flat bindings into one row per
// principal/host/resource tuple.
func BuildACLMatrix(bindings []ACLBinding) []ACLMatrixRow {
	type key struct{ principal, host, rtype, rname, pattern string }
	idx := map[key]*ACLMatrixRow{}
	var rows []ACLMatrixRow
	for _, b := range bindings {
		k := key{b.Principal, b.Host, b.ResourceType, b.ResourceName, b.Pattern}
		row, ok := idx[k]
		if !ok {
			rows = append(rows, ACLMatrixRow{
				Principal: b.Principal, Host: b.Host,
				ResourceType: b.ResourceType, ResourceName: b.ResourceName, Pattern: b.Pattern,
				Allow: map[string]bool{}, Deny: map[string]bool{},
			})
			row = &rows[len(rows)-1]
			idx[k] = row
		}
		if b.Permission == ACLPermissionDeny {
			row.Deny[b.Operation] = true
		} else {
			row.Allow[b.Operation] = true
		}
	}
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if a.Principal != b.Principal {
			return a.Principal < b.Principal
		}
		if a.ResourceType != b.ResourceType {
			return a.ResourceType < b.ResourceType
		}
		if a.ResourceName != b.ResourceName {
			return a.ResourceName < b.ResourceName
		}
		return a.Host < b.Host
	})
	return rows
}

func validateACLRequest(req ACLRequest) error {
	principal := NormalizePrincipal(req.Principal)
	if principal == "" {
		return errors.New("请填写 Principal（例如 alice 或 User:alice）")
	}
	rtype := normalizeACLResourceType(req.ResourceType)
	if rtype == "" {
		return errors.New("请选择 ACL 资源类型（Topic / Group / Cluster）")
	}
	rname := strings.TrimSpace(req.ResourceName)
	if rtype == ACLResourceCluster {
		rname = ACLClusterResourceName
	}
	if rtype != ACLResourceCluster && rname == "" {
		return errors.New("请填写资源名称（Topic 或 Group 名称）")
	}
	return nil
}

// CreateACLs creates the ACL entries described by req and returns how many
// entries were created.
func CreateACLs(ctx context.Context, p ClusterProfile, req ACLRequest) (int, error) {
	if err := validateACLRequest(req); err != nil {
		return 0, err
	}
	p.Normalize()
	if err := p.GuardWrite(WriteModifyACL); err != nil {
		return 0, err
	}
	if problems := p.Validate(); len(problems) > 0 {
		return 0, errors.New(problems[0])
	}
	ops, err := aclOperations(req.Operations, false)
	if err != nil {
		return 0, err
	}
	principal := NormalizePrincipal(req.Principal)
	host := NormalizeACLHost(req.Host)
	rtype := normalizeACLResourceType(req.ResourceType)
	rname := strings.TrimSpace(req.ResourceName)
	if rtype == ACLResourceCluster {
		rname = ACLClusterResourceName
	}
	pattern := normalizeACLPattern(req.Pattern)
	perm := normalizeACLPermission(req.Permission)

	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)

	b := kadm.NewACLs()
	if err := applyACLResource(b, rtype, rname); err != nil {
		return 0, err
	}
	if perm == ACLPermissionDeny {
		b.Deny(principal).DenyHosts(host)
	} else {
		b.Allow(principal).AllowHosts(host)
	}
	b.Operations(ops...)
	if pattern == ACLPatternPrefixed {
		b.ResourcePatternType(kadm.ACLPatternPrefixed)
	} else {
		b.ResourcePatternType(kadm.ACLPatternLiteral)
	}
	results, err := adm.CreateACLs(cctx, b)
	if err != nil {
		return 0, errors.New(FriendlyError(err))
	}
	created := 0
	var firstErr error
	for _, r := range results {
		if r.Err != nil {
			if firstErr == nil {
				firstErr = r.Err
			}
			continue
		}
		created++
	}
	debugf("acl", "CreateACLs principal=%q host=%q resource=%s/%s pattern=%s perm=%s ops=%v created=%d",
		principal, host, rtype, rname, pattern, perm, req.Operations, created)
	if firstErr != nil && created == 0 {
		return 0, errors.New(FriendlyError(firstErr))
	}
	return created, nil
}

// DeleteACLs removes the exact ACL entries described by req and returns how
// many entries were deleted.
func DeleteACLs(ctx context.Context, p ClusterProfile, req ACLRequest) (int, error) {
	if err := validateACLRequest(req); err != nil {
		return 0, err
	}
	p.Normalize()
	if err := p.GuardWrite(WriteModifyACL); err != nil {
		return 0, err
	}
	if problems := p.Validate(); len(problems) > 0 {
		return 0, errors.New(problems[0])
	}
	ops, err := aclOperations(req.Operations, true)
	if err != nil {
		return 0, err
	}
	principal := NormalizePrincipal(req.Principal)
	host := NormalizeACLHost(req.Host)
	rtype := normalizeACLResourceType(req.ResourceType)
	rname := strings.TrimSpace(req.ResourceName)
	if rtype == ACLResourceCluster {
		rname = ACLClusterResourceName
	}
	pattern := normalizeACLPattern(req.Pattern)
	perm := normalizeACLPermission(req.Permission)

	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return 0, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(cl)

	b := kadm.NewACLs()
	if err := applyACLResource(b, rtype, rname); err != nil {
		return 0, err
	}
	if perm == ACLPermissionDeny {
		b.Deny(principal).DenyHosts(host)
	} else {
		b.Allow(principal).AllowHosts(host)
	}
	b.Operations(ops...)
	if pattern == ACLPatternPrefixed {
		b.ResourcePatternType(kadm.ACLPatternPrefixed)
	} else {
		b.ResourcePatternType(kadm.ACLPatternLiteral)
	}
	results, err := adm.DeleteACLs(cctx, b)
	if err != nil {
		return 0, errors.New(FriendlyError(err))
	}
	deleted := 0
	var firstErr error
	for _, r := range results {
		if r.Err != nil {
			if firstErr == nil {
				firstErr = r.Err
			}
			continue
		}
		deleted += len(r.Deleted)
	}
	debugf("acl", "DeleteACLs principal=%q host=%q resource=%s/%s pattern=%s perm=%s ops=%v deleted=%d",
		principal, host, rtype, rname, pattern, perm, req.Operations, deleted)
	if firstErr != nil && deleted == 0 {
		return 0, errors.New(FriendlyError(firstErr))
	}
	return deleted, nil
}
