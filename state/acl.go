// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
)

// ACLData is the reactive state of the ACL permission matrix view. Each
// connected profile owns its own instance so several clusters can be managed
// side by side without mixing their rules.
type ACLData struct {
	Bindings   *ui.Signal[[]kafka.ACLBinding]
	Loading    *ui.Signal[bool]
	Loaded     *ui.Signal[bool]
	Err        *ui.Signal[string]
	Notice     *ui.Signal[string]
	Submitting *ui.Signal[bool]
}

func newACLData() *ACLData {
	return &ACLData{
		Bindings:   ui.NewSignalFunc([]kafka.ACLBinding{}, nil),
		Loading:    ui.NewSignal(false),
		Loaded:     ui.NewSignal(false),
		Err:        ui.NewSignal(""),
		Notice:     ui.NewSignal(""),
		Submitting: ui.NewSignal(false),
	}
}

func resetACLData(a *ACLData) {
	if a == nil {
		return
	}
	a.Bindings.Set([]kafka.ACLBinding{})
	a.Loading.Set(false)
	a.Loaded.Set(false)
	a.Err.Set("")
	a.Notice.Set("")
	a.Submitting.Set(false)
}

// ACLs returns the ACL state of the active profile, falling back to a shared
// instance when no profile is selected.
func (s *AppState) ACLs() *ACLData {
	id := s.ActiveProfileID.Peek()
	if id == "" {
		if s.aclData == nil {
			s.aclData = newACLData()
		}
		return s.aclData
	}
	return s.Runtime(id).ACL
}

// OpenACLTab opens (or focuses) the ACL management tab of the active profile
// and loads the current ACL bindings.
func (s *AppState) OpenACLTab(c *ui.Context) {
	s.OpenACLTabFor(c, s.ActiveProfileID.Peek())
}

// OpenACLTabFor opens (or focuses) the ACL management tab of one explicit
// connected profile and loads ACL bindings into that profile's runtime only.
func (s *AppState) OpenACLTabFor(c *ui.Context, profileID string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Description: tr("在左侧选择一个连接并点击“连接”")})
		}
		return
	}
	s.ActivateProfile(c, p.ID)
	s.SettingsOpen.Set(false)
	if s.GovernanceOpen != nil {
		s.GovernanceOpen.Set(false)
	}
	s.ensureSingletonTab(TabACL, p.ID, "acl:"+p.ID, tr("ACL 权限"))
	if acl := s.Runtime(p.ID).ACL; !acl.Loaded.Peek() && !acl.Loading.Peek() {
		s.loadACLsFor(c, p.ID)
	}
}

// LoadACLs fetches every ACL binding of the active profile into its ACL
// state. The full listing is loaded so the matrix can be filtered locally
// without another round trip.
func (s *AppState) LoadACLs(c *ui.Context) {
	id := s.ActiveProfileID.Peek()
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.loadACLsFor(c, id)
}

// loadACLsFor loads the ACL bindings of one connected profile into that
// profile's own ACL state, so async reloads never touch another connection.
func (s *AppState) loadACLsFor(c *ui.Context, id string) {
	p, ok := s.connectedProfile(id)
	if !ok {
		return
	}
	acl := s.Runtime(id).ACL
	if acl.Loading.Peek() {
		return
	}
	acl.Loading.Set(true)
	acl.Err.Set("")
	s.Debugf("acl", tr("加载 ACL 列表 %s"), p.Name)
	s.RunProfileAsync(c, p.ID, 30*time.Second, func(ctx context.Context) ([]kafka.ACLBinding, error) {
		return kafka.ListACLs(ctx, p, kafka.ACLFilter{})
	}, func(list []kafka.ACLBinding, err error) {
		acl.Loading.Set(false)
		acl.Loaded.Set(true)
		if err != nil {
			msg := kafka.FriendlyError(err)
			acl.Err.Set(msg)
			s.Debugf("acl", tr("加载 ACL 失败：%s"), msg)
			return
		}
		s.Debugf("acl", tr("加载 ACL 成功：%d 条规则"), len(list))
		acl.Bindings.Set(list)
	})
}

// LoadACLsFor refreshes the ACL bindings of one explicit profile into that
// profile's isolated ACL state.
func (s *AppState) LoadACLsFor(c *ui.Context, profileID string) {
	if profileID == "" {
		return
	}
	s.loadACLsFor(c, profileID)
}

// CreateACLs creates the ACL entries described by req on the active profile
// and reloads the list. Read-only profiles are blocked before any broker call.
func (s *AppState) CreateACLs(c *ui.Context, req kafka.ACLRequest) {
	s.CreateACLsFor(c, s.ActiveProfileID.Peek(), req)
}

// CreateACLsFor creates ACL entries on one explicit profile so an ACL dialog
// cannot spill into another connected cluster after a profile switch.
func (s *AppState) CreateACLsFor(c *ui.Context, profileID string, req kafka.ACLRequest) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Type: "error"})
		}
		return
	}
	if s.writeBlocked(c, p, kafka.WriteModifyACL) {
		return
	}
	acl := s.Runtime(p.ID).ACL
	if acl.Submitting.Peek() {
		return
	}
	acl.Submitting.Set(true)
	acl.Notice.Set("")
	acl.Err.Set("")
	s.Debugf("acl", tr("添加 ACL：Principal=%s Host=%s 资源=%s:%s 操作=%v"),
		req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Operations)
	s.RunProfileAsync(c, p.ID, 30*time.Second, func(ctx context.Context) (int, error) {
		return kafka.CreateACLs(ctx, p, req)
	}, func(n int, err error) {
		acl.Submitting.Set(false)
		resource := strings.TrimSpace(req.ResourceType + ":" + req.ResourceName)
		detail := fmt.Sprintf("principal=%s host=%s pattern=%s operations=%s", req.Principal, req.Host, req.Pattern, strings.Join(req.Operations, ","))
		if err != nil {
			msg := kafka.FriendlyError(err)
			acl.Err.Set(msg)
			s.auditWrite(p, "create_acl", strings.ToLower(req.ResourceType), resource, AuditResultFailed, detail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("添加 ACL 失败"), Description: msg, Type: "error"})
			}
			s.Debugf("acl", tr("添加 ACL 失败：%s"), msg)
			return
		}
		s.auditWrite(p, "create_acl", strings.ToLower(req.ResourceType), resource, AuditResultOK, fmt.Sprintf("%s rules=%d", detail, n), nil)
		notice := fmt.Sprintf(tr("已添加 %d 条 ACL 规则"), n)
		acl.Notice.Set(notice)
		if c != nil {
			c.AddToast(ui.Toast{Title: notice})
		}
		s.Debugf("acl", "%s", notice)
		s.loadACLsFor(c, p.ID)
	})
}

// DeleteACLs deletes the ACL entries matching req on the active profile and
// reloads the list.
func (s *AppState) DeleteACLs(c *ui.Context, req kafka.ACLRequest) {
	s.DeleteACLsFor(c, s.ActiveProfileID.Peek(), req)
}

// DeleteACLsFor deletes ACL entries on one explicit profile.
func (s *AppState) DeleteACLsFor(c *ui.Context, profileID string, req kafka.ACLRequest) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Type: "error"})
		}
		return
	}
	if s.writeBlocked(c, p, kafka.WriteModifyACL) {
		return
	}
	acl := s.Runtime(p.ID).ACL
	if acl.Submitting.Peek() {
		return
	}
	acl.Submitting.Set(true)
	acl.Notice.Set("")
	acl.Err.Set("")
	s.Debugf("acl", tr("撤销 ACL：Principal=%s Host=%s 资源=%s:%s 操作=%v"),
		req.Principal, req.Host, req.ResourceType, req.ResourceName, req.Operations)
	s.RunProfileAsync(c, p.ID, 30*time.Second, func(ctx context.Context) (int, error) {
		return kafka.DeleteACLs(ctx, p, req)
	}, func(n int, err error) {
		acl.Submitting.Set(false)
		resource := strings.TrimSpace(req.ResourceType + ":" + req.ResourceName)
		detail := fmt.Sprintf("principal=%s host=%s pattern=%s operations=%s", req.Principal, req.Host, req.Pattern, strings.Join(req.Operations, ","))
		if err != nil {
			msg := kafka.FriendlyError(err)
			acl.Err.Set(msg)
			s.auditWrite(p, "delete_acl", strings.ToLower(req.ResourceType), resource, AuditResultFailed, detail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("撤销 ACL 失败"), Description: msg, Type: "error"})
			}
			s.Debugf("acl", tr("撤销 ACL 失败：%s"), msg)
			return
		}
		s.auditWrite(p, "delete_acl", strings.ToLower(req.ResourceType), resource, AuditResultOK, fmt.Sprintf("%s rules=%d", detail, n), nil)
		notice := fmt.Sprintf(tr("已撤销 %d 条 ACL 规则"), n)
		acl.Notice.Set(notice)
		if c != nil {
			c.AddToast(ui.Toast{Title: notice})
		}
		s.Debugf("acl", "%s", notice)
		s.loadACLsFor(c, p.ID)
	})
}

// ACLReadWriteOperations is the operation set granted or revoked by the
// one-click read/write shortcuts.
var ACLReadWriteOperations = []string{"read", "write", "describe"}

// GrantACLReadWrite grants read, write and describe on a resource to the
// active profile.
func (s *AppState) GrantACLReadWrite(c *ui.Context, principal, host, resourceType, resourceName, pattern string) {
	s.GrantACLReadWriteFor(c, s.ActiveProfileID.Peek(), principal, host, resourceType, resourceName, pattern)
}

// GrantACLReadWriteFor grants read/write/describe ACLs on one explicit profile.
func (s *AppState) GrantACLReadWriteFor(c *ui.Context, profileID, principal, host, resourceType, resourceName, pattern string) {
	s.CreateACLsFor(c, profileID, kafka.ACLRequest{
		Principal:    principal,
		Host:         host,
		ResourceType: resourceType,
		ResourceName: resourceName,
		Pattern:      pattern,
		Permission:   kafka.ACLPermissionAllow,
		Operations:   append([]string(nil), ACLReadWriteOperations...),
	})
}

// RevokeACLReadWrite revokes read, write and describe on a resource from the
// active profile.
func (s *AppState) RevokeACLReadWrite(c *ui.Context, principal, host, resourceType, resourceName, pattern string) {
	s.RevokeACLReadWriteFor(c, s.ActiveProfileID.Peek(), principal, host, resourceType, resourceName, pattern)
}

// RevokeACLReadWriteFor revokes read/write/describe ACLs on one explicit
// profile.
func (s *AppState) RevokeACLReadWriteFor(c *ui.Context, profileID, principal, host, resourceType, resourceName, pattern string) {
	s.DeleteACLsFor(c, profileID, kafka.ACLRequest{
		Principal:    principal,
		Host:         host,
		ResourceType: resourceType,
		ResourceName: resourceName,
		Pattern:      pattern,
		Permission:   kafka.ACLPermissionAllow,
		Operations:   append([]string(nil), ACLReadWriteOperations...),
	})
}
