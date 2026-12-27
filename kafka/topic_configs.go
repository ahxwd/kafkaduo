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
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// TopicConfig is one configuration entry of a topic as reported by the
// broker's DescribeConfigs response.
type TopicConfig struct {
	Name          string               `json:"name"`
	Value         string               `json:"value"`
	HasValue      bool                 `json:"has_value"`
	Sensitive     bool                 `json:"sensitive,omitempty"`
	ReadOnly      bool                 `json:"read_only,omitempty"`
	Source        string               `json:"source"`       // raw Kafka source, e.g. DYNAMIC_TOPIC_CONFIG
	SourceLabel   string               `json:"source_label"` // Topic / Default / Static Broker / ...
	IsCustom      bool                 `json:"is_custom"`    // overridden at topic level (source == DYNAMIC_TOPIC_CONFIG)
	IsDefault     bool                 `json:"is_default"`   // built-in default (source == DEFAULT_CONFIG)
	Type          string               `json:"type,omitempty"`
	Documentation string               `json:"documentation,omitempty"`
	Synonyms      []TopicConfigSynonym `json:"synonyms,omitempty"`
}

// TopicConfigSynonym is a fallback value for a config key, in order of
// preference (for example the default behind a topic-level override).
type TopicConfigSynonym struct {
	Name        string `json:"name"`
	Value       string `json:"value"`
	Source      string `json:"source"`
	SourceLabel string `json:"source_label"`
}

// TopicConfigChange is one staged alteration: set a new value, or remove the
// topic-level override so the broker default applies again.
type TopicConfigChange struct {
	Name      string `json:"name"`
	OldValue  string `json:"old_value"`
	OldSource string `json:"old_source"`
	NewValue  string `json:"new_value"`
	Remove    bool   `json:"remove"` // true = delete the custom override
}

// configSourceInfo maps Kafka's config source enum to its raw name and a
// short display label. "Topic" means a topic-level override, "Default" the
// built-in default, "Static Broker" a read-only broker setting.
func configSourceInfo(src kmsg.ConfigSource) (raw, label string) {
	switch src {
	case kmsg.ConfigSourceDynamicTopicConfig:
		return "DYNAMIC_TOPIC_CONFIG", "Topic"
	case kmsg.ConfigSourceDynamicBrokerConfig:
		return "DYNAMIC_BROKER_CONFIG", "Dynamic Broker"
	case kmsg.ConfigSourceDynamicDefaultBrokerConfig:
		return "DYNAMIC_DEFAULT_BROKER_CONFIG", "Default Broker"
	case kmsg.ConfigSourceStaticBrokerConfig:
		return "STATIC_BROKER_CONFIG", "Static Broker"
	case kmsg.ConfigSourceDefaultConfig:
		return "DEFAULT_CONFIG", "Default"
	case kmsg.ConfigSourceDynamicBrokerLoggerConfig:
		return "DYNAMIC_BROKER_LOGGER_CONFIG", "Broker Logger"
	default:
		return "UNKNOWN", "Unknown"
	}
}

func configTypeLabel(t kmsg.ConfigType) string {
	switch t {
	case kmsg.ConfigTypeBoolean:
		return "Boolean"
	case kmsg.ConfigTypeString:
		return "String"
	case kmsg.ConfigTypeInt:
		return "Int"
	case kmsg.ConfigTypeShort:
		return "Short"
	case kmsg.ConfigTypeLong:
		return "Long"
	case kmsg.ConfigTypeDouble:
		return "Double"
	case kmsg.ConfigTypeList:
		return "List"
	case kmsg.ConfigTypeClass:
		return "Class"
	case kmsg.ConfigTypePassword:
		return "Password"
	default:
		return ""
	}
}

// DescribeTopicConfigs queries every configuration entry of a topic with its
// current value, source (Topic / Default / Static Broker …) and synonyms.
func DescribeTopicConfigs(ctx context.Context, p ClusterProfile, topic string) ([]TopicConfig, error) {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return nil, errors.New("Topic 名称不能为空")
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, errors.New(problems[0])
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 20*time.Second)
	defer cancel()
	return describeTopicConfigsWithClient(cctx, cl, topic)
}

func describeTopicConfigsWithClient(ctx context.Context, cl *kgo.Client, topic string) ([]TopicConfig, error) {
	req := kmsg.NewDescribeConfigsRequest()
	req.IncludeSynonyms = true
	req.IncludeDocumentation = true
	resource := kmsg.NewDescribeConfigsRequestResource()
	resource.ResourceType = kmsg.ConfigResourceTypeTopic
	resource.ResourceName = topic
	req.Resources = append(req.Resources, resource)

	raw, err := cl.Request(ctx, &req)
	if err != nil {
		return nil, errors.New(FriendlyError(err))
	}
	resp, ok := raw.(*kmsg.DescribeConfigsResponse)
	if !ok || resp == nil {
		return nil, errors.New("Broker 返回了无法识别的 DescribeConfigs 响应")
	}
	if len(resp.Resources) == 0 {
		return nil, fmt.Errorf("Topic %q 未返回任何配置", topic)
	}
	return parseTopicConfigsResource(resp.Resources[0])
}

// DescribeTopicsConfigs fetches configurations for several topics in one
// connection. It is read-only and returns per-topic errors so one missing or
// unauthorized topic does not hide the others. The returned error only
// reports a failure to build the connection.
func DescribeTopicsConfigs(ctx context.Context, p ClusterProfile, topics []string) (map[string][]TopicConfig, map[string]error, error) {
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return nil, nil, errors.New(problems[0])
	}
	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return nil, nil, err
	}
	defer cl.Close()
	configs, errs := DescribeTopicsConfigsWithClient(ctx, cl, topics)
	return configs, errs, nil
}

// DescribeTopicsConfigsWithClient fetches configurations for several topics
// over an existing session client, batching resources to bound request size.
// It never closes cl.
func DescribeTopicsConfigsWithClient(ctx context.Context, cl *kgo.Client, topics []string) (map[string][]TopicConfig, map[string]error) {
	configs := map[string][]TopicConfig{}
	errs := map[string]error{}
	if cl == nil {
		for _, topic := range topics {
			if name := strings.TrimSpace(topic); name != "" {
				errs[name] = errors.New("Kafka 客户端未连接")
			}
		}
		return configs, errs
	}
	names := make([]string, 0, len(topics))
	seen := map[string]bool{}
	for _, raw := range topics {
		name := strings.TrimSpace(raw)
		if name == "" || seen[name] {
			continue
		}
		seen[name] = true
		names = append(names, name)
	}
	const batchSize = 50
	for start := 0; start < len(names); start += batchSize {
		end := min(start+batchSize, len(names))
		chunk := names[start:end]
		req := kmsg.NewDescribeConfigsRequest()
		req.IncludeSynonyms = true
		req.IncludeDocumentation = true
		for _, name := range chunk {
			resource := kmsg.NewDescribeConfigsRequestResource()
			resource.ResourceType = kmsg.ConfigResourceTypeTopic
			resource.ResourceName = name
			req.Resources = append(req.Resources, resource)
		}
		raw, err := cl.Request(ctx, &req)
		if err != nil {
			friendly := errors.New(FriendlyError(err))
			for _, name := range chunk {
				errs[name] = friendly
			}
			continue
		}
		resp, ok := raw.(*kmsg.DescribeConfigsResponse)
		if !ok || resp == nil {
			bad := errors.New("Broker 返回了无法识别的 DescribeConfigs 响应")
			for _, name := range chunk {
				errs[name] = bad
			}
			continue
		}
		answered := map[string]bool{}
		for _, r := range resp.Resources {
			name := strings.TrimSpace(r.ResourceName)
			if name == "" {
				continue
			}
			if list, perr := parseTopicConfigsResource(r); perr != nil {
				errs[name] = perr
			} else {
				configs[name] = list
			}
			answered[name] = true
		}
		for _, name := range chunk {
			if !answered[name] {
				errs[name] = fmt.Errorf("Topic %q 未返回任何配置", name)
			}
		}
	}
	return configs, errs
}

func parseTopicConfigsResource(r kmsg.DescribeConfigsResponseResource) ([]TopicConfig, error) {
	if err := kerr.ErrorForCode(r.ErrorCode); err != nil {
		msg := FriendlyError(err)
		if r.ErrorMessage != nil && strings.TrimSpace(*r.ErrorMessage) != "" {
			msg += "（" + strings.TrimSpace(*r.ErrorMessage) + "）"
		}
		return nil, errors.New(msg)
	}
	out := make([]TopicConfig, 0, len(r.Configs))
	for _, c := range r.Configs {
		srcRaw, srcLabel := configSourceInfo(c.Source)
		tc := TopicConfig{
			Name:        c.Name,
			Source:      srcRaw,
			SourceLabel: srcLabel,
			Sensitive:   c.IsSensitive,
			// ReadOnly is only meaningful for non-dynamic entries; Kafka's
			// own docs note the flag can be stale, so also check the source.
			ReadOnly:  c.ReadOnly && c.Source != kmsg.ConfigSourceDynamicTopicConfig,
			IsCustom:  c.Source == kmsg.ConfigSourceDynamicTopicConfig,
			IsDefault: c.Source == kmsg.ConfigSourceDefaultConfig,
			Type:      configTypeLabel(c.ConfigType),
		}
		if c.Value != nil {
			tc.Value = *c.Value
			tc.HasValue = true
		}
		if c.Documentation != nil {
			tc.Documentation = strings.TrimSpace(*c.Documentation)
		}
		for _, syn := range c.ConfigSynonyms {
			sRaw, sLabel := configSourceInfo(syn.Source)
			s := TopicConfigSynonym{Name: syn.Name, Source: sRaw, SourceLabel: sLabel}
			if syn.Value != nil {
				s.Value = *syn.Value
			}
			tc.Synonyms = append(tc.Synonyms, s)
		}
		out = append(out, tc)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// ValidateConfigChanges checks a batch of staged changes before any request
// is sent: names must be present and unique, and a set must carry a value.
func ValidateConfigChanges(changes []TopicConfigChange) error {
	if len(changes) == 0 {
		return errors.New("没有需要保存的配置变更")
	}
	seen := map[string]bool{}
	for _, ch := range changes {
		name := strings.TrimSpace(ch.Name)
		if name == "" {
			return errors.New("配置项名称不能为空")
		}
		if seen[name] {
			return fmt.Errorf("配置项 %q 在变更中重复出现", name)
		}
		seen[name] = true
		if ch.Remove {
			continue
		}
		if strings.TrimSpace(ch.NewValue) == "" {
			return fmt.Errorf("配置项 %q 的新值不能为空（如需恢复默认请使用“恢复默认”）", name)
		}
	}
	return nil
}

// AlterTopicConfigs applies a batch of config changes to a topic using the
// incremental alter API: SetConfig sets a topic-level value, DeleteConfig
// removes the override so the default applies again.
func AlterTopicConfigs(ctx context.Context, p ClusterProfile, topic string, changes []TopicConfigChange) error {
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return errors.New("Topic 名称不能为空")
	}
	if err := p.GuardWrite(WriteAlterTopicConfig); err != nil {
		return err
	}
	if err := ValidateConfigChanges(changes); err != nil {
		return err
	}
	p.Normalize()
	if problems := p.Validate(); len(problems) > 0 {
		return errors.New(problems[0])
	}

	// Sort by name so the request and any error message are deterministic.
	sorted := append([]TopicConfigChange(nil), changes...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	alters := make([]kadm.AlterConfig, 0, len(sorted))
	for _, ch := range sorted {
		name := strings.TrimSpace(ch.Name)
		if ch.Remove {
			alters = append(alters, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: name})
			continue
		}
		val := strings.TrimSpace(ch.NewValue)
		alters = append(alters, kadm.AlterConfig{Op: kadm.SetConfig, Name: name, Value: &val})
	}

	cl, _, err := BuildClient(ctx, p)
	if err != nil {
		return err
	}
	defer cl.Close()
	cctx, cancel := withTimeout(ctx, 20*time.Second)
	defer cancel()
	return alterTopicConfigsWithClient(cctx, cl, topic, alters)
}

func alterTopicConfigsWithClient(ctx context.Context, cl *kgo.Client, topic string, alters []kadm.AlterConfig) error {
	resps, err := kadm.NewClient(cl).AlterTopicConfigs(ctx, alters, topic)
	if err != nil {
		return errors.New(FriendlyError(err))
	}
	if len(resps) == 0 {
		return fmt.Errorf("Broker 未返回 Topic %q 的配置修改结果", topic)
	}
	found := false
	for _, r := range resps {
		if r.Name != "" && r.Name != topic {
			continue
		}
		found = true
		if r.Err != nil {
			msg := FriendlyError(r.Err)
			if strings.TrimSpace(r.ErrMessage) != "" {
				msg += "（" + strings.TrimSpace(r.ErrMessage) + "）"
			}
			return errors.New(msg)
		}
	}
	if !found {
		return fmt.Errorf("Broker 未返回 Topic %q 的配置修改结果", topic)
	}
	return nil
}
