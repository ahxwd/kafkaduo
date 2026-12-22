// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package state

import (
	"errors"
	"fmt"
	"strings"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// Connection template governance: export connection shapes (without any
// credential material) as shareable JSON documents, and import them back
// with conflict resolution. Folder depth, folder caps and the connection cap
// are enforced on import exactly like manual adds and backup restores.

// TemplateConflict chooses what happens when an imported connection's name
// already exists in the configuration.
type TemplateConflict string

const (
	// TemplateSkip drops conflicting entries.
	TemplateSkip TemplateConflict = "skip"
	// TemplateRename imports conflicting entries under a numbered name.
	TemplateRename TemplateConflict = "rename"
	// TemplateMerge overwrites the existing connection's configuration with
	// the template's (keeping its ID, name, folder and stored credentials).
	TemplateMerge TemplateConflict = "merge"
)

// EffectiveTemplateConflict validates a strategy choice.
func EffectiveTemplateConflict(v string) TemplateConflict {
	switch TemplateConflict(v) {
	case TemplateSkip, TemplateRename, TemplateMerge:
		return TemplateConflict(v)
	default:
		return TemplateSkip
	}
}

// TemplateBundle is a parsed template document, ready for preview or apply.
type TemplateBundle struct {
	Connections []kafka.ClusterProfile
	Folders     []string
}

// TemplateImportResult reports what ApplyTemplateBundle did.
type TemplateImportResult struct {
	Added          int
	Merged         int
	Skipped        int
	FoldersCreated []string
}

// TemplateImportPreview summarizes a template against the current
// configuration so the import dialog can show the impact before applying.
type TemplateImportPreview struct {
	Total           int
	Conflicts       int
	ConflictNames   []string
	FoldersToCreate []string
	HasProd         bool
}

// exportFoldersFor collects the folder paths (with implicit ancestors) of
// the given profiles, in a stable order.
func exportFoldersFor(profiles []kafka.ClusterProfile) []string {
	seen := map[string]bool{}
	var out []string
	add := func(name string) {
		name = NormalizeFolderPathLenient(name)
		if name == "" {
			return
		}
		for _, prefix := range folderAncestorKeys(name) {
			if seen[prefix] {
				continue
			}
			seen[prefix] = true
			out = append(out, prefix)
		}
	}
	for _, p := range profiles {
		add(p.Folder)
	}
	return out
}

// ExportTemplateBundle serializes the given profiles as a credential-free
// template document. Sanitization happens inside storage.ExportTemplates so
// a caller can never write a secret by accident.
func (s *AppState) ExportTemplateBundle(profiles []kafka.ClusterProfile) ([]byte, error) {
	return storage.ExportTemplates(profiles, exportFoldersFor(profiles))
}

// folderParentMap builds a parent link for every folder path (including
// implicit ancestors) for cycle detection.
func folderParentMap(folders []string) map[string]string {
	parents := map[string]string{}
	for _, f := range folders {
		clean := NormalizeFolderPathLenient(f)
		if clean == "" {
			continue
		}
		for _, prefix := range folderAncestorKeys(clean) {
			if _, ok := parents[prefix]; ok {
				continue
			}
			parents[prefix] = FolderParent(prefix)
		}
	}
	return parents
}

// folderGraphHasCycle reports whether following parent links from any folder
// revisits a folder. Paths produced by SplitFolderPath cannot form cycles,
// but the guard keeps template import safe if the folder model ever grows
// explicit parent references (or a malformed source supplies one).
func folderGraphHasCycle(parents map[string]string) bool {
	for start := range parents {
		seen := map[string]bool{}
		for cur := start; cur != ""; cur = parents[cur] {
			if seen[cur] {
				return true
			}
			seen[cur] = true
			next, ok := parents[cur]
			if !ok {
				break
			}
			if next == cur {
				return true
			}
		}
	}
	return false
}

// validateTemplateFolders normalizes a template's folder list, expands
// implicit ancestors, enforces MaxFolderDepth / MaxFolders and rejects
// cyclic parent relationships.
func validateTemplateFolders(folders []string) ([]string, error) {
	seen := map[string]bool{}
	out := make([]string, 0, len(folders))
	for _, raw := range folders {
		clean, err := NormalizeFolderPath(raw)
		if err != nil {
			return nil, fmt.Errorf("%s：%w", strings.TrimSpace(raw), err)
		}
		if clean == "" {
			continue
		}
		for _, prefix := range folderAncestorKeys(clean) {
			if seen[prefix] {
				continue
			}
			if len(out) >= MaxFolders {
				return nil, ErrTooManyFolders
			}
			seen[prefix] = true
			out = append(out, prefix)
		}
	}
	if folderGraphHasCycle(folderParentMap(out)) {
		return nil, errors.New(tr("模板文件夹存在循环引用"))
	}
	return out, nil
}

// ParseTemplateBundle validates a template document without applying it.
// Every credential-like field is stripped (a template can never smuggle a
// secret into the configuration), and folder paths deeper than
// MaxFolderDepth, malformed folder names and duplicate connection names are
// rejected so a corrupt or malicious template cannot produce a broken tree.
func ParseTemplateBundle(raw []byte) (*TemplateBundle, error) {
	connections, foldersRaw, err := storage.ImportTemplates(raw)
	if err != nil {
		return nil, err
	}
	folders, err := validateTemplateFolders(foldersRaw)
	if err != nil {
		return nil, err
	}
	bundle := &TemplateBundle{Folders: folders}
	seenNames := map[string]bool{}
	for i, p := range connections {
		// Never accept credential material from an imported template.
		p = kafka.SanitizeTemplateProfile(p)
		rawEnv := p.Env
		p.Normalize()
		if strings.TrimSpace(p.Name) == "" {
			p.Name = fmt.Sprintf("%s %d", tr("导入连接"), i+1)
		}
		if strings.TrimSpace(rawEnv) != "" && !kafka.IsSupportedEnv(strings.TrimSpace(rawEnv)) {
			return nil, fmt.Errorf("%s：%s（%s）", p.Name, tr("无效的环境标签"), rawEnv)
		}
		folder, ferr := NormalizeFolderPath(p.Folder)
		if ferr != nil {
			return nil, fmt.Errorf("%s：%w", p.Name, ferr)
		}
		p.Folder = folder
		key := templateKey(p.Folder, p.Name)
		if seenNames[key] {
			return nil, fmt.Errorf("%s：%s", p.Name, tr("模板中存在同名连接"))
		}
		seenNames[key] = true
		bundle.Connections = append(bundle.Connections, p)
	}
	if len(bundle.Connections) == 0 {
		return nil, errors.New(tr("模板中没有连接配置"))
	}
	return bundle, nil
}

func templateKey(folder, name string) string {
	return strings.ToLower(NormalizeFolderPathLenient(folder)) + "\x00" + strings.ToLower(strings.TrimSpace(name))
}

// folderAncestorKeys returns every ancestor path key of path (including
// path itself).
func folderAncestorKeys(path string) []string {
	parts := SplitFolderPath(path)
	keys := make([]string, 0, len(parts))
	for i := 1; i <= len(parts); i++ {
		keys = append(keys, strings.Join(parts[:i], "/"))
	}
	return keys
}

// mergeTemplateInto overwrites dst's connection configuration with tpl's,
// keeping dst's identity (ID), display name, folder, environment tag,
// read-only lock and stored credentials. A template carries no credentials,
// and credentials.json is keyed by the unchanged ID, so SASL / ksqlDB
// passwords survive a merge untouched; keeping ReadOnly also means a merge
// can never silently unlock a locked profile.
func mergeTemplateInto(dst *kafka.ClusterProfile, tpl kafka.ClusterProfile) {
	dst.DiscoveryMode = tpl.DiscoveryMode
	dst.ZKDiscoveryEnabled = tpl.ZKDiscoveryEnabled
	dst.BootstrapServers = tpl.BootstrapServers
	dst.ZKHosts = tpl.ZKHosts
	dst.ZKChroot = tpl.ZKChroot
	dst.ZKTimeoutMs = tpl.ZKTimeoutMs
	dst.KafkaVersion = tpl.KafkaVersion
	dst.ClientID = tpl.ClientID
	dst.AllowExtraOverrideClientID = tpl.AllowExtraOverrideClientID
	dst.SecurityProtocol = tpl.SecurityProtocol
	dst.SASLMechanism = tpl.SASLMechanism
	dst.SASLUsername = tpl.SASLUsername
	dst.TLSInsecureSkipVerify = tpl.TLSInsecureSkipVerify
	// Template extras are non-sensitive by construction; keep any
	// credential-bearing extras already stored on dst (for example a
	// sasl.jaas.config secret) so a merge never drops saved credentials.
	extras := make([]kafka.ExtraPropItem, 0, len(tpl.ExtraProperties)+len(dst.ExtraProperties))
	extras = append(extras, tpl.ExtraProperties...)
	for _, item := range dst.ExtraProperties {
		if kafka.SensitiveExtraKey(item.Key) {
			extras = append(extras, item)
		}
	}
	dst.ExtraProperties = extras
	dst.KSQLDBURL = tpl.KSQLDBURL
	dst.KSQLDBUsername = tpl.KSQLDBUsername
	dst.KSQLDBInsecureSkipVerify = tpl.KSQLDBInsecureSkipVerify
}

// rebaseTemplateBundle returns a copy whose connection and folder paths are
// placed under base (empty = top level) with depth re-validated after the
// join. A template exported from a subtree and imported elsewhere can never
// exceed MaxFolderDepth, and a cycle in the folder graph is rejected.
func rebaseTemplateBundle(bundle *TemplateBundle, base string) (*TemplateBundle, error) {
	rebase := func(folder string) (string, error) {
		clean, err := NormalizeFolderPath(JoinFolderPath(base, folder))
		if err != nil {
			return "", err
		}
		return clean, nil
	}
	out := &TemplateBundle{}
	seenFolders := map[string]bool{}
	addRebased := func(clean string) error {
		if clean == "" {
			return nil
		}
		for _, prefix := range folderAncestorKeys(clean) {
			if seenFolders[prefix] {
				continue
			}
			if len(out.Folders) >= MaxFolders {
				return ErrTooManyFolders
			}
			seenFolders[prefix] = true
			out.Folders = append(out.Folders, prefix)
		}
		return nil
	}
	for _, f := range bundle.Folders {
		clean, err := rebase(f)
		if err != nil {
			return nil, err
		}
		if err := addRebased(clean); err != nil {
			return nil, err
		}
	}
	for _, p := range bundle.Connections {
		folder, err := rebase(p.Folder)
		if err != nil {
			return nil, fmt.Errorf("%s：%w", p.Name, err)
		}
		p.Folder = folder
		out.Connections = append(out.Connections, p)
		if err := addRebased(folder); err != nil {
			return nil, err
		}
	}
	if folderGraphHasCycle(folderParentMap(out.Folders)) {
		return nil, errors.New(tr("模板文件夹存在循环引用"))
	}
	return out, nil
}

// PreviewTemplateImport summarizes how bundle would apply under baseFolder
// (empty = top level): total rows, conflicts against existing connections
// (folder + name, case-insensitive), missing folders that would be created,
// and whether any row targets the prod environment.
func (s *AppState) PreviewTemplateImport(bundle *TemplateBundle, baseFolder string) (*TemplateImportPreview, error) {
	if bundle == nil {
		return nil, errors.New(tr("模板中没有连接配置"))
	}
	base, err := NormalizeFolderPath(baseFolder)
	if err != nil {
		return nil, err
	}
	if base != "" && !s.FolderExists(base) {
		return nil, errors.New(tr("目标文件夹不存在"))
	}
	rebased, err := rebaseTemplateBundle(bundle, base)
	if err != nil {
		return nil, err
	}
	existing := map[string]bool{}
	for _, p := range s.Profiles.Peek() {
		existing[templateKey(p.Folder, p.Name)] = true
	}
	preview := &TemplateImportPreview{Total: len(rebased.Connections)}
	for _, p := range rebased.Connections {
		key := templateKey(p.Folder, p.Name)
		if existing[key] {
			preview.Conflicts++
			preview.ConflictNames = append(preview.ConflictNames, p.Name)
		}
		if kafka.NormalizeEnv(p.Env) == kafka.EnvProd {
			preview.HasProd = true
		}
	}
	present := map[string]bool{}
	for _, f := range s.FolderList() {
		present[f] = true
	}
	for _, f := range rebased.Folders {
		if present[f] {
			continue
		}
		if len(present) >= MaxFolders {
			return nil, ErrTooManyFolders
		}
		preview.FoldersToCreate = append(preview.FoldersToCreate, f)
		present[f] = true
	}
	return preview, nil
}

// ApplyTemplateBundle imports a template at the top level with the chosen
// conflict strategy.
func (s *AppState) ApplyTemplateBundle(c *ui.Context, raw []byte, strategy TemplateConflict) (*TemplateImportResult, error) {
	return s.ApplyTemplateBundleAt(c, raw, strategy, "")
}

// ApplyTemplateBundleAt imports a template with the chosen conflict strategy,
// placing every folder/connection under baseFolder ("" = top level):
//
//   - skip: conflicting connections are dropped;
//   - rename: conflicting connections are imported under numbered names
//     ("name (2)") with fresh IDs and client.ids;
//   - merge: the existing connection is overwritten with the template's
//     configuration, keeping its ID, name, folder, env/read-only flags and
//     stored credentials.
//
// Conflict lookup is by name within the target folder (case-insensitive).
// Missing folders are created (respecting MaxFolders) and MaxConnections
// applies to every strategy. The template is re-validated and stripped of
// credentials before anything changes. All writes persist in the same order
// as a manual save (folder preferences, then credentials + connections).
func (s *AppState) ApplyTemplateBundleAt(c *ui.Context, raw []byte, strategy TemplateConflict, baseFolder string) (*TemplateImportResult, error) {
	bundle, err := ParseTemplateBundle(raw)
	if err != nil {
		return nil, err
	}
	strategy = EffectiveTemplateConflict(string(strategy))
	base, err := NormalizeFolderPath(baseFolder)
	if err != nil {
		return nil, err
	}
	if base != "" && !s.FolderExists(base) {
		return nil, errors.New(tr("目标文件夹不存在"))
	}
	bundle, err = rebaseTemplateBundle(bundle, base)
	if err != nil {
		return nil, err
	}

	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	existingIdx := map[string]int{}
	taken := map[string]bool{}
	for i := range profiles {
		key := templateKey(profiles[i].Folder, profiles[i].Name)
		existingIdx[key] = i
		taken[key] = true
	}

	folders := append([]string(nil), s.FolderList()...)
	folderIndex := map[string]bool{}
	for _, f := range folders {
		folderIndex[f] = true
	}
	var foldersCreated []string
	ensureFolders := func(path string) error {
		if path == "" {
			return nil
		}
		for _, key := range folderAncestorKeys(path) {
			if folderIndex[key] {
				continue
			}
			if len(folders)+len(foldersCreated) >= MaxFolders {
				return ErrTooManyFolders
			}
			folderIndex[key] = true
			foldersCreated = append(foldersCreated, key)
		}
		return nil
	}
	for _, f := range bundle.Folders {
		if err := ensureFolders(f); err != nil {
			return nil, err
		}
	}

	result := &TemplateImportResult{}
	var added []kafka.ClusterProfile
	addedIdx := map[string]int{}
	for i := range bundle.Connections {
		tpl := bundle.Connections[i]
		if err := ensureFolders(tpl.Folder); err != nil {
			return nil, err
		}
		key := templateKey(tpl.Folder, tpl.Name)
		_, conflictExisting := existingIdx[key]
		addIdx, conflictAdded := addedIdx[key]
		switch {
		case !conflictExisting && !conflictAdded:
			if len(profiles)+len(added) >= MaxConnections {
				return nil, ErrTooManyConnections
			}
			// Brand-new connection: fresh ID and client.id so a re-import
			// never produces a duplicate broker client identity.
			tpl.ID = kafka.NewID()
			tpl.ClientID = kafka.NewClientID()
			taken[key] = true
			addedIdx[key] = len(added)
			added = append(added, tpl)
			result.Added++
		case strategy == TemplateSkip:
			result.Skipped++
		case strategy == TemplateRename:
			if len(profiles)+len(added) >= MaxConnections {
				return nil, ErrTooManyConnections
			}
			tpl.Name = uniqueTemplateName(tpl.Name, taken, tpl.Folder)
			tpl.ID = kafka.NewID()
			tpl.ClientID = kafka.NewClientID()
			key = templateKey(tpl.Folder, tpl.Name)
			taken[key] = true
			addedIdx[key] = len(added)
			added = append(added, tpl)
			result.Added++
		case conflictExisting:
			idx := existingIdx[key]
			mergeTemplateInto(&profiles[idx], tpl)
			result.Merged++
		default:
			mergeTemplateInto(&added[addIdx], tpl)
			result.Merged++
		}
	}
	if len(foldersCreated) > 0 {
		folders = append(folders, foldersCreated...)
		s.saveFolderPrefs(c, folders)
	}
	result.FoldersCreated = foldersCreated
	if len(added) > 0 {
		profiles = append(profiles, added...)
	}
	if len(added) > 0 || result.Merged > 0 {
		s.Profiles.Set(profiles)
		s.SaveProfiles(c)
	}
	if len(added) > 0 || result.Merged > 0 || len(foldersCreated) > 0 {
		s.Debugf("template", tr("导入连接模板：新增 %d，合并 %d，跳过 %d，新建文件夹 %d"),
			result.Added, result.Merged, result.Skipped, len(result.FoldersCreated))
	}
	return result, nil
}

// uniqueTemplateName appends " (2)", " (3)", … until the name is free in the
// folder. taken is keyed by templateKey (folder + lowercased name).
func uniqueTemplateName(name string, taken map[string]bool, folder string) string {
	if !taken[templateKey(folder, name)] {
		return name
	}
	for n := 2; n < MaxConnections; n++ {
		candidate := fmt.Sprintf("%s (%d)", name, n)
		if !taken[templateKey(folder, candidate)] {
			return candidate
		}
	}
	return name + " (" + kafka.NewID() + ")"
}
