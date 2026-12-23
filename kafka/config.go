// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package kafka holds the pure-Go protocol and domain layer of KafkaDuo:
// profile validation, ZooKeeper discovery, client construction, admin,
// consume, produce and consumer-group operations. It does not depend on
// the UI toolkit so that it can be tested and reused on its own.
package kafka

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// Connection environment tags.
const (
	EnvDev     = "dev"
	EnvTest    = "test"
	EnvStaging = "staging"
	EnvProd    = "prod"
)

var envOptions = []string{EnvDev, EnvTest, EnvStaging, EnvProd}

// EnvOptions returns a copy of the supported connection environment tags.
func EnvOptions() []string {
	return append([]string(nil), envOptions...)
}

// IsSupportedEnv reports whether v is one of EnvOptions.
func IsSupportedEnv(v string) bool {
	v = strings.ToLower(strings.TrimSpace(v))
	for _, opt := range envOptions {
		if opt == v {
			return true
		}
	}
	return false
}

// NormalizeEnv canonicalises an environment tag. Empty or unknown values
// fall back to dev so legacy profiles without env stay editable.
func NormalizeEnv(v string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	if IsSupportedEnv(v) {
		return v
	}
	return EnvDev
}

// WriteOp identifies a mutating operation for the read-only and risk guards.
type WriteOp string

const (
	WriteCreateTopic        WriteOp = "create_topic"
	WriteDeleteTopic        WriteOp = "delete_topic"
	WriteAlterTopicConfig   WriteOp = "alter_topic_config"
	WriteAddPartitions      WriteOp = "add_partitions"
	WriteDeleteRecords      WriteOp = "delete_records"
	WriteSendMessage        WriteOp = "send_message"
	WriteResetGroupOffsets  WriteOp = "reset_group_offsets"
	WriteDeleteGroup        WriteOp = "delete_group"
	WriteModifyACL          WriteOp = "modify_acl"
	WriteKSQL               WriteOp = "ksql_write"
	WriteReassignPartitions WriteOp = "reassign_partitions"
)

var writeOpLabels = map[WriteOp]string{
	WriteCreateTopic:        "创建 Topic",
	WriteDeleteTopic:        "删除 Topic",
	WriteAlterTopicConfig:   "修改 Topic 配置",
	WriteAddPartitions:      "增加分区",
	WriteDeleteRecords:      "删除记录",
	WriteSendMessage:        "发送消息",
	WriteResetGroupOffsets:  "修改消费组 Offset",
	WriteDeleteGroup:        "删除消费组",
	WriteModifyACL:          "修改 ACL 权限",
	WriteKSQL:               "执行 ksqlDB 写命令",
	WriteReassignPartitions: "重分配副本",
}

// WriteOpLabel returns the short Chinese label of a write operation.
func WriteOpLabel(op WriteOp) string {
	if label, ok := writeOpLabels[op]; ok {
		return label
	}
	return string(op)
}

// ErrReadOnly is returned when a write operation is attempted on a read-only
// connection profile.
var ErrReadOnly = errors.New("只读模式已开启，禁止执行写操作")

// GuardWrite returns an error when the profile is locked read-only. It is the
// last line of defence: the state and UI layers check the same rule first so
// users get immediate feedback without a network round-trip.
func (p ClusterProfile) GuardWrite(op WriteOp) error {
	if !p.ReadOnly {
		return nil
	}
	return fmt.Errorf("%w：%s", ErrReadOnly, WriteOpLabel(op))
}

// RequiresTypedConfirm reports whether op is a high-risk operation that needs
// the resource name typed again in the confirmation dialog. Only prod
// connections escalate to this level.
func (p ClusterProfile) RequiresTypedConfirm(op WriteOp) bool {
	if p.EffectiveEnv() != EnvProd {
		return false
	}
	switch op {
	case WriteDeleteTopic, WriteAlterTopicConfig, WriteAddPartitions,
		WriteDeleteRecords, WriteResetGroupOffsets, WriteDeleteGroup,
		WriteModifyACL, WriteReassignPartitions:
		return true
	}
	return false
}

// Discovery modes.
const (
	DiscoveryBootstrap = "bootstrap"
	DiscoveryZooKeeper = "zookeeper"
)

// Security protocols supported in the first release.
const (
	SecurityPlaintext     = "PLAINTEXT"
	SecuritySASLPlaintext = "SASL_PLAINTEXT"
	SecuritySASLSSL       = "SASL_SSL"
)

// DefaultZKTimeout is used when a profile does not set zk_timeout_ms.
const DefaultZKTimeout = 10 * time.Second

// KafkaVersionOptions lists the Kafka cluster protocol versions the form
// lets the user pick. Newer releases can be added at the front of the list.
var kafkaVersionOptions = []string{
	"0.10.0", "0.10.1", "0.10.2",
	"0.11", "1.0", "1.1", "2.0", "2.1", "2.2", "2.3", "2.4", "2.5", "2.6", "2.7", "2.8",
	"3.0", "3.1", "3.2", "3.3", "3.4", "3.5", "3.6", "3.7",
}

// DefaultKafkaVersion is used when a profile does not select a version.
const DefaultKafkaVersion = "3.7"

// KafkaVersionOptions returns a copy of the supported Kafka cluster versions.
func KafkaVersionOptions() []string {
	return append([]string(nil), kafkaVersionOptions...)
}

// IsSupportedKafkaVersion reports whether v is one of KafkaVersionOptions.
func IsSupportedKafkaVersion(v string) bool {
	v = strings.TrimSpace(v)
	for _, opt := range kafkaVersionOptions {
		if opt == v {
			return true
		}
	}
	return false
}

// ExtraPropItem is one row of the ordered ExtraProperties list. Disabled rows
// stay in the profile (so they can be switched back on) but never reach the
// client.
type ExtraPropItem struct {
	Key     string `json:"key"`
	Value   string `json:"value"`
	Enabled bool   `json:"enabled"`
	Note    string `json:"note,omitempty"`
}

// ClusterProfile is the persisted description of one cluster connection.
type ClusterProfile struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	GroupName string `json:"group_name,omitempty"`
	// Folder is the user-created sidebar folder this connection belongs to.
	// Empty means the connection is shown at the top level.
	Folder string `json:"folder,omitempty"`

	// Environment tag (dev / test / staging / prod) and read-only lock. Both
	// are optional in JSON so older configs and imports stay valid; an empty
	// env normalises to dev and read_only defaults to false.
	Env      string `json:"env,omitempty"`
	ReadOnly bool   `json:"read_only,omitempty"`
	// EnvColor overrides the workspace top warning border colour
	// (red/orange/yellow/green/blue/purple/gray, or "" to follow the
	// environment default: prod red, staging orange, test green, dev none).
	EnvColor string `json:"env_color,omitempty"`

	// Discovery. Broker direct connect (BootstrapServers) and ZooKeeper
	// discovery (ZKDiscoveryEnabled + ZKHosts) can be used together; either
	// one alone is also valid. DiscoveryMode is kept for backwards
	// compatibility with older saved profiles ("zookeeper" enables ZK).
	DiscoveryMode      string `json:"discovery_mode,omitempty"`
	ZKDiscoveryEnabled bool   `json:"zk_discovery_enabled,omitempty"`
	BootstrapServers   string `json:"bootstrap_servers,omitempty"`
	ZKHosts            string `json:"zk_hosts,omitempty"`
	ZKChroot           string `json:"zk_chroot,omitempty"`
	ZKTimeoutMs        int    `json:"zk_timeout_ms,omitempty"`

	// KafkaVersion is the cluster Kafka protocol version used to cap the
	// negotiated client protocol versions (0.11 .. 3.7).
	KafkaVersion string `json:"kafka_version,omitempty"`

	// Client identity
	ClientID                   string `json:"client_id"`
	AllowExtraOverrideClientID bool   `json:"allow_extra_override_client_id"`

	// Security
	SecurityProtocol      string `json:"security_protocol"`
	SASLMechanism         string `json:"sasl_mechanism,omitempty"`
	SASLUsername          string `json:"sasl_username,omitempty"`
	SASLPassword          string `json:"sasl_password,omitempty"`
	TLSInsecureSkipVerify bool   `json:"tls_insecure_skip_verify,omitempty"`

	// Flexible extension properties
	ExtraProperties []ExtraPropItem `json:"extra_properties,omitempty"`

	// Optional ksqlDB REST endpoint integration. When KSQLDBURL is empty the
	// ksqlDB features stay hidden/disabled for this connection. The password
	// is isolated to credentials.json on save, like the Kafka SASL password.
	KSQLDBURL                string `json:"ksqldb_url,omitempty"`
	KSQLDBUsername           string `json:"ksqldb_username,omitempty"`
	KSQLDBPassword           string `json:"ksqldb_password,omitempty"`
	KSQLDBInsecureSkipVerify bool   `json:"ksqldb_insecure_skip_verify,omitempty"`
}

// NewProfile returns a profile with sensible first-run defaults. Every call
// gets a fresh random ID and client.id so concurrently added connections
// never share a client identity.
func NewProfile() ClusterProfile {
	return ClusterProfile{
		ID:               NewID(),
		Env:              EnvDev,
		DiscoveryMode:    DiscoveryBootstrap,
		SecurityProtocol: SecurityPlaintext,
		SASLMechanism:    SASLPlain,
		ZKTimeoutMs:      int(DefaultZKTimeout / time.Millisecond),
		KafkaVersion:     DefaultKafkaVersion,
		ClientID:         NewClientID(),
		// ZooKeeper root path is the common default; Normalize canonicalises
		// it to "" and the UI always renders "" as "/".
		ZKChroot: "/",
	}
}

// NewClientID returns a random client.id ("kafkaduo-" + 12 hex chars). It is
// used for new connections and regenerated when a connection is duplicated so
// each cluster connection appears as a distinct client on the broker.
func NewClientID() string {
	return "kafkaduo-" + randomSuffix(6)
}

// NewID returns a short random identifier for a profile.
func NewID() string {
	return "conn-" + randomSuffix(6)
}

func randomSuffix(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "000000"
	}
	return hex.EncodeToString(b)
}

// NormalizeChroot canonicalises a ZooKeeper chroot path:
//
//	""            -> ""
//	"/"           -> ""
//	"kafka"       -> "/kafka"
//	"/kafka/"     -> "/kafka"
//	"/biz/kafka/" -> "/biz/kafka"
func NormalizeChroot(raw string) string {
	s := strings.TrimSpace(raw)
	s = strings.Trim(s, "/")
	if s == "" {
		return ""
	}
	parts := strings.Split(s, "/")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		out = append(out, p)
	}
	if len(out) == 0 {
		return ""
	}
	return "/" + strings.Join(out, "/")
}

// ChrootDisplay renders the canonical chroot for the UI ("/" for the root).
func ChrootDisplay(raw string) string {
	if c := NormalizeChroot(raw); c != "" {
		return c
	}
	return "/"
}

// ParseHostPorts splits a comma separated "host:port" list, trimming spaces
// and empty entries, and validates each address.
func ParseHostPorts(raw string) ([]string, error) {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		p = strings.TrimPrefix(p, "PLAINTEXT://")
		p = strings.TrimPrefix(p, "SASL_PLAINTEXT://")
		p = strings.TrimPrefix(p, "SASL_SSL://")
		p = strings.TrimPrefix(p, "SSL://")
		host, port, err := net.SplitHostPort(p)
		if err != nil {
			return nil, fmt.Errorf("地址 %q 需要 host:port 格式", p)
		}
		if host == "" {
			return nil, fmt.Errorf("地址 %q 缺少主机名", p)
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, fmt.Errorf("地址 %q 的端口无效", p)
		}
		out = append(out, net.JoinHostPort(host, port))
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("至少需要一个 host:port 地址")
	}
	return out, nil
}

// Normalize trims user input and fills defaults without touching the password.
func (p *ClusterProfile) Normalize() {
	p.ID = strings.TrimSpace(p.ID)
	p.Name = clampRunes(strings.TrimSpace(p.Name), MaxProfileNameRunes)
	p.GroupName = clampRunes(strings.TrimSpace(p.GroupName), MaxProfileLabelRunes)
	p.Folder = clampRunes(strings.TrimSpace(p.Folder), MaxProfileLabelRunes)
	p.Env = NormalizeEnv(p.Env)
	p.EnvColor = NormalizeEnvColor(p.EnvColor)
	p.DiscoveryMode = strings.ToLower(strings.TrimSpace(p.DiscoveryMode))
	if p.DiscoveryMode == DiscoveryZooKeeper && !p.ZKDiscoveryEnabled {
		// Legacy profiles used discovery_mode=zookeeper for ZooKeeper only;
		// they had no zk_discovery_enabled field and ignored bootstrap.
		p.ZKDiscoveryEnabled = true
		p.BootstrapServers = ""
	}
	if p.ZKDiscoveryEnabled {
		p.DiscoveryMode = DiscoveryZooKeeper
	} else if p.DiscoveryMode == "" {
		p.DiscoveryMode = DiscoveryBootstrap
	}
	p.BootstrapServers = clampChars(strings.TrimSpace(p.BootstrapServers), MaxBootstrapChars)
	p.ZKHosts = clampChars(strings.TrimSpace(p.ZKHosts), MaxBootstrapChars)
	p.ZKChroot = NormalizeChroot(p.ZKChroot)
	if p.ZKTimeoutMs <= 0 {
		p.ZKTimeoutMs = int(DefaultZKTimeout / time.Millisecond)
	}
	p.KafkaVersion = strings.TrimSpace(p.KafkaVersion)
	if p.KafkaVersion == "" {
		p.KafkaVersion = DefaultKafkaVersion
	}
	p.ClientID = strings.TrimSpace(p.ClientID)
	if p.ClientID == "" {
		// Legacy profiles saved without a client.id get a random one instead
		// of failing validation.
		p.ClientID = NewClientID()
	}
	p.SecurityProtocol = strings.ToUpper(strings.TrimSpace(p.SecurityProtocol))
	if p.SecurityProtocol == "" {
		p.SecurityProtocol = SecurityPlaintext
	}
	p.SASLMechanism = strings.ToUpper(strings.TrimSpace(p.SASLMechanism))
	if p.SASLMechanism == "" {
		p.SASLMechanism = SASLPlain
	}
	p.SASLUsername = clampChars(strings.TrimSpace(p.SASLUsername), MaxCredentialChars)
	p.SASLPassword = clampChars(p.SASLPassword, MaxCredentialChars)
	p.KSQLDBURL = clampChars(strings.TrimRight(strings.TrimSpace(p.KSQLDBURL), "/"), MaxBootstrapChars)
	p.KSQLDBUsername = clampChars(strings.TrimSpace(p.KSQLDBUsername), MaxCredentialChars)
	if p.ID == "" {
		p.ID = NewID()
	}
	// Bound extra properties so a pathological import cannot carry millions
	// of entries or megabyte-sized values: keep the first 64 rows, trim keys
	// and clamp each value's length. Values stay otherwise verbatim.
	if len(p.ExtraProperties) > MaxExtraProperties {
		p.ExtraProperties = p.ExtraProperties[:MaxExtraProperties]
	}
	for i := range p.ExtraProperties {
		p.ExtraProperties[i].Key = clampChars(strings.TrimSpace(p.ExtraProperties[i].Key), MaxExtraPropKeyChars)
		p.ExtraProperties[i].Value = clampChars(p.ExtraProperties[i].Value, MaxExtraPropValueChars)
	}
}

// Per-field character bounds applied by Normalize. They are far above any
// real-world value (the longest plausible bootstrap list or JAAS config is a
// few hundred bytes) yet they keep a hostile import from shipping unbounded
// strings into storage, memory and rendering.
const (
	MaxProfileNameRunes    = 100
	MaxProfileLabelRunes   = 100
	MaxBootstrapChars      = 500
	MaxCredentialChars     = 256
	maxClientIDChars       = 128
	MaxExtraProperties     = 64
	MaxExtraPropKeyChars   = 128
	MaxExtraPropValueChars = 8192
)

// clampRunes trims s to at most limit runes, preserving the leading part.
func clampRunes(s string, limit int) string {
	if limit <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= limit {
		return s
	}
	return string(r[:limit])
}

// clampChars trims s to at most limit bytes without splitting a rune.
func clampChars(s string, limit int) string {
	if limit <= 0 || len(s) <= limit {
		return s
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// EffectiveEnv returns the normalised environment tag (dev when unset).
func (p ClusterProfile) EffectiveEnv() string {
	return NormalizeEnv(p.Env)
}

// Environment border colours. Each connection can override the default
// warning border colour; the default follows the environment tag so a
// production window is immediately recognisable.
var envColorOptions = []string{"", "red", "orange", "yellow", "green", "blue", "purple", "gray"}

var envColorHex = map[string]string{
	"":       "",
	"red":    "#dc2626",
	"orange": "#ea580c",
	"yellow": "#ca8a04",
	"green":  "#16a34a",
	"blue":   "#2563eb",
	"purple": "#7c3aed",
	"gray":   "#64748b",
}

// EnvColorOptions returns the supported border colour presets. The empty
// value means "follow the environment default".
func EnvColorOptions() []string {
	return append([]string(nil), envColorOptions...)
}

// NormalizeEnvColor canonicalises a border colour preset; unknown values
// become "" (follow the environment default).
func NormalizeEnvColor(v string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	if _, ok := envColorHex[v]; ok {
		return v
	}
	return ""
}

// EnvColorHex maps a colour preset to its hex value.
func EnvColorHex(name string) string {
	return envColorHex[NormalizeEnvColor(name)]
}

// EffectiveEnvColor returns the colour preset of the connection: the explicit
// override when set, otherwise the environment default (prod red, staging
// orange, test green, dev none).
func (p ClusterProfile) EffectiveEnvColor() string {
	if c := NormalizeEnvColor(p.EnvColor); c != "" {
		return c
	}
	switch p.EffectiveEnv() {
	case EnvProd:
		return "red"
	case EnvStaging:
		return "orange"
	case EnvTest:
		return "green"
	default:
		return ""
	}
}

// EffectiveEnvColorHex returns the hex colour of the warning border, or ""
// when the connection has no warning border.
func (p ClusterProfile) EffectiveEnvColorHex() string {
	return EnvColorHex(p.EffectiveEnvColor())
}

// IsProd reports whether the connection targets the production environment.
func (p ClusterProfile) IsProd() bool {
	return p.EffectiveEnv() == EnvProd
}

// UsesZKDiscovery reports whether ZooKeeper discovery is enabled for the
// profile. It can be combined with direct bootstrap.servers.
func (p ClusterProfile) UsesZKDiscovery() bool {
	return p.ZKDiscoveryEnabled || strings.EqualFold(strings.TrimSpace(p.DiscoveryMode), DiscoveryZooKeeper)
}

// UsesBootstrap reports whether the profile has direct bootstrap.servers.
func (p ClusterProfile) UsesBootstrap() bool {
	return strings.TrimSpace(p.BootstrapServers) != ""
}

// EffectiveKafkaVersion returns the selected Kafka version (default 3.7).
func (p ClusterProfile) EffectiveKafkaVersion() string {
	if v := strings.TrimSpace(p.KafkaVersion); v != "" {
		return v
	}
	return DefaultKafkaVersion
}

// UsesSASL reports whether the profile authenticates with SASL.
func (p ClusterProfile) UsesSASL() bool {
	return p.SecurityProtocol == SecuritySASLPlaintext || p.SecurityProtocol == SecuritySASLSSL
}

// UsesTLS reports whether the profile connects over TLS.
func (p ClusterProfile) UsesTLS() bool {
	return p.SecurityProtocol == SecuritySASLSSL
}

// ZKTimeout returns the configured ZooKeeper session timeout.
func (p ClusterProfile) ZKTimeout() time.Duration {
	if p.ZKTimeoutMs <= 0 {
		return DefaultZKTimeout
	}
	return time.Duration(p.ZKTimeoutMs) * time.Millisecond
}

// Validate checks the profile and returns human readable problems (Chinese,
// shown directly in the connection dialog). An empty slice means valid.
func (p ClusterProfile) Validate() []string {
	var problems []string
	if strings.TrimSpace(p.Name) == "" {
		problems = append(problems, "请填写连接名称")
	}
	if strings.TrimSpace(p.ClientID) == "" {
		problems = append(problems, "请填写 client.id（显式客户端标识）")
	}
	mode := strings.ToLower(strings.TrimSpace(p.DiscoveryMode))
	if mode != "" && mode != DiscoveryBootstrap && mode != DiscoveryZooKeeper {
		problems = append(problems, fmt.Sprintf("未知的发现方式 %q", p.DiscoveryMode))
	}
	if p.Env != "" && !IsSupportedEnv(p.Env) {
		problems = append(problems, fmt.Sprintf("未知的环境标识 %q", p.Env))
	}
	bootstrap := strings.TrimSpace(p.BootstrapServers)
	zkEnabled := p.UsesZKDiscovery()
	if bootstrap != "" {
		if _, err := ParseHostPorts(bootstrap); err != nil {
			problems = append(problems, "bootstrap.servers："+err.Error())
		}
	}
	if zkEnabled {
		if strings.TrimSpace(p.ZKHosts) == "" {
			problems = append(problems, "ZooKeeper 发现需要填写 zk_hosts")
		} else if _, err := ParseHostPorts(p.ZKHosts); err != nil {
			problems = append(problems, "zk_hosts："+err.Error())
		}
	}
	if bootstrap == "" && !zkEnabled {
		problems = append(problems, "请填写 bootstrap.servers，或启用 ZooKeeper 发现并填写 zk_hosts")
	}
	if v := strings.TrimSpace(p.KafkaVersion); v != "" && !IsSupportedKafkaVersion(v) {
		problems = append(problems, fmt.Sprintf("不支持的 Kafka 版本 %q（可选 %s）", v, strings.Join(kafkaVersionOptions, " / ")))
	}
	switch p.SecurityProtocol {
	case SecurityPlaintext:
	case SecuritySASLPlaintext, SecuritySASLSSL:
		mech, user, pass, saslErr := p.EffectiveSASL()
		if saslErr != nil {
			problems = append(problems, saslErr.Error())
		} else {
			switch mech {
			case SASLPlain, SASLScramSHA256, SASLScramSHA512:
			default:
				problems = append(problems, fmt.Sprintf("当前版本仅支持 PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 认证机制，收到 %q", mech))
			}
			if strings.TrimSpace(user) == "" {
				problems = append(problems, "SASL 认证需要填写用户名")
			}
			if pass == "" {
				problems = append(problems, "SASL 认证需要填写密码")
			}
		}
	case "":
		problems = append(problems, "请选择安全协议")
	default:
		problems = append(problems, fmt.Sprintf("未知的安全协议 %q", p.SecurityProtocol))
	}
	if strings.TrimSpace(p.KSQLDBURL) != "" {
		if err := ValidateKSQLDBURL(p.KSQLDBURL); err != nil {
			problems = append(problems, "ksqlDB URL："+err.Error())
		}
	}
	seen := map[string]int{}
	for i, item := range p.ExtraProperties {
		if !item.Enabled {
			continue
		}
		if strings.TrimSpace(item.Key) == "" {
			problems = append(problems, fmt.Sprintf("扩展属性第 %d 行已启用但 Key 为空", i+1))
			continue
		}
		if prev, ok := seen[strings.TrimSpace(item.Key)]; ok {
			problems = append(problems, fmt.Sprintf("扩展属性 %q 在第 %d 行与第 %d 行重复，后者将覆盖前者", item.Key, prev+1, i+1))
		}
		seen[strings.TrimSpace(item.Key)] = i
	}
	return problems
}

// EffectiveSource names where an effective property came from.
type EffectiveSource string

const (
	SourceDefault  EffectiveSource = "默认基线"
	SourceExtra    EffectiveSource = "扩展属性"
	SourceForm     EffectiveSource = "表单字段"
	SourceClientID EffectiveSource = "显式 client.id"
)

// EffectiveEntry is one line of the effective configuration preview.
type EffectiveEntry struct {
	Key    string          `json:"key"`
	Value  string          `json:"value"`
	Source EffectiveSource `json:"source"`
	Masked bool            `json:"masked,omitempty"`
	Note   string          `json:"note,omitempty"`
}

// EffectiveConfig is the merged view of what will be handed to the client.
type EffectiveConfig struct {
	Entries           []EffectiveEntry `json:"entries"`
	ClientID          string           `json:"client_id"`
	Unmapped          []string         `json:"unmapped,omitempty"` // extra keys franz-go has no direct option for
	ClientIDFromExtra bool             `json:"client_id_from_extra,omitempty"`
}

// IsSensitiveKey reports whether a property value should be masked in previews.
func IsSensitiveKey(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	for _, frag := range []string{"password", "secret", "token", "jaas.config"} {
		if strings.Contains(k, frag) {
			return true
		}
	}
	return false
}

// MaskValue hides a sensitive value while keeping whether it is set visible.
func MaskValue(v string) string {
	if v == "" {
		return ""
	}
	return "••••••••"
}

// Effective computes the merged configuration using the documented priority
// (low -> high):
//
//	security & timeout baseline -> enabled ExtraProperties in order ->
//	explicit form fields (security_protocol, sasl.*) -> explicit client.id
//	(unless the profile lets ExtraProperties override it).
func (p ClusterProfile) Effective(resolvedBootstrap string) EffectiveConfig {
	// Ordered accumulation: later sources overwrite earlier values but keep
	// the position of the first occurrence, so the preview reads naturally.
	type slot struct {
		key    string
		value  string
		source EffectiveSource
		masked bool
		note   string
	}
	var order []string
	slots := map[string]*slot{}
	set := func(key, value string, src EffectiveSource, note string) {
		key = strings.TrimSpace(key)
		if key == "" {
			return
		}
		if s, ok := slots[key]; ok {
			s.value = value
			s.source = src
			s.note = note
			s.masked = IsSensitiveKey(key)
			return
		}
		order = append(order, key)
		slots[key] = &slot{key: key, value: value, source: src, masked: IsSensitiveKey(key), note: note}
	}

	// Resolve SASL settings once so an enabled sasl.jaas.config extra
	// property can supply mechanism/credentials when the form is empty.
	saslMech, saslUser, saslPass, saslErr := p.EffectiveSASL()
	if saslErr != nil {
		saslMech, saslUser, saslPass = defaultStr(p.SASLMechanism, SASLPlain), p.SASLUsername, p.SASLPassword
	}

	// 1. Baseline defaults.
	set("security.protocol", defaultStr(p.SecurityProtocol, SecurityPlaintext), SourceDefault, "")
	if p.UsesSASL() {
		set("sasl.mechanism", defaultStr(saslMech, SASLPlain), SourceDefault, "")
	}
	set("request.timeout.ms", "30000", SourceDefault, "客户端默认请求超时基线")
	set("metadata.max.age.ms", "300000", SourceDefault, "元数据刷新基线")

	// 2. ExtraProperties, in order, enabled only.
	extraClientID := ""
	for _, item := range p.ExtraProperties {
		if !item.Enabled {
			continue
		}
		key := strings.TrimSpace(item.Key)
		if key == "" {
			continue
		}
		if key == "client.id" {
			extraClientID = item.Value
		}
		set(key, item.Value, SourceExtra, item.Note)
	}

	// 3. Explicit form fields.
	set("security.protocol", defaultStr(p.SecurityProtocol, SecurityPlaintext), SourceForm, "")
	if p.UsesSASL() {
		set("sasl.mechanism", defaultStr(saslMech, SASLPlain), SourceForm, "")
		set("sasl.username", saslUser, SourceForm, "")
		set("sasl.password", saslPass, SourceForm, "")
	} else {
		// Plaintext profiles do not carry SASL credentials.
		delete(slots, "sasl.username")
		delete(slots, "sasl.password")
	}

	// 4. client.id: explicit field wins unless override is allowed and an
	// enabled extra property provides one.
	clientID := strings.TrimSpace(p.ClientID)
	fromExtra := false
	if p.AllowExtraOverrideClientID && strings.TrimSpace(extraClientID) != "" {
		clientID = strings.TrimSpace(extraClientID)
		fromExtra = true
		set("client.id", clientID, SourceExtra, "由扩展属性覆盖显式 client.id")
	} else {
		set("client.id", clientID, SourceClientID, "")
	}

	ec := EffectiveConfig{ClientID: clientID, ClientIDFromExtra: fromExtra}
	for _, k := range order {
		s := slots[k]
		val := s.value
		if s.masked {
			val = MaskValue(val)
		}
		ec.Entries = append(ec.Entries, EffectiveEntry{
			Key: s.key, Value: val, Source: s.source, Masked: s.masked, Note: s.note,
		})
	}

	// Report extra keys that franz-go has no direct mapping for.
	seen := map[string]bool{}
	for _, item := range p.ExtraProperties {
		if !item.Enabled {
			continue
		}
		k := strings.TrimSpace(item.Key)
		if k == "" || k == "client.id" || seen[k] {
			continue
		}
		seen[k] = true
		if _, ok := extraOptionKeys[k]; !ok {
			ec.Unmapped = append(ec.Unmapped, k)
		}
	}
	sort.Strings(ec.Unmapped)
	return ec
}

func defaultStr(v, fallback string) string {
	if strings.TrimSpace(v) == "" {
		return fallback
	}
	return v
}

// EffectiveJSON renders the preview as indented JSON for copy/paste.
func (ec EffectiveConfig) JSON() string {
	b, _ := json.MarshalIndent(ec, "", "  ")
	return string(b)
}

// Clone returns a deep copy of the profile.
func (p ClusterProfile) Clone() ClusterProfile {
	c := p
	if p.ExtraProperties != nil {
		c.ExtraProperties = append([]ExtraPropItem(nil), p.ExtraProperties...)
	}
	return c
}

// PropertyPreset is a quick-insert template for ExtraProperties.
type PropertyPreset struct {
	ID          string          `json:"id"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Items       []ExtraPropItem `json:"items"`
}

// Presets returns the built-in quick-insert property templates.
func Presets() []PropertyPreset {
	return []PropertyPreset{
		{
			ID:          "low-latency",
			Name:        "低延迟调试",
			Description: "缩短 fetch 等待与元数据缓存，适合调试时快速看到新消息",
			Items: []ExtraPropItem{
				{Key: "fetch.wait.max.ms", Value: "100", Enabled: true, Note: "低延迟调试"},
				{Key: "fetch.min.bytes", Value: "1", Enabled: true, Note: "低延迟调试"},
				{Key: "metadata.max.age.ms", Value: "10000", Enabled: true, Note: "低延迟调试"},
			},
		},
		{
			ID:          "large-fetch",
			Name:        "大消息拉取",
			Description: "提高单次拉取上限，适合大 Value 或批量预览",
			Items: []ExtraPropItem{
				{Key: "fetch.max.bytes", Value: "52428800", Enabled: true, Note: "大消息拉取"},
				{Key: "max.partition.fetch.bytes", Value: "10485760", Enabled: true, Note: "大消息拉取"},
				{Key: "fetch.wait.max.ms", Value: "500", Enabled: true, Note: "大消息拉取"},
			},
		},
		{
			ID:          "timeout",
			Name:        "超时与重试调优",
			Description: "放宽请求/连接超时并调整重试退避，适合跨公网或高延迟链路",
			Items: []ExtraPropItem{
				{Key: "request.timeout.ms", Value: "30000", Enabled: true, Note: "超时调优"},
				{Key: "socket.timeout.ms", Value: "30000", Enabled: true, Note: "超时调优"},
				{Key: "retry.backoff.ms", Value: "500", Enabled: true, Note: "超时调优"},
				{Key: "reconnect.backoff.ms", Value: "1000", Enabled: true, Note: "超时调优"},
			},
		},
		{
			ID:          "client-id",
			Name:        "client.id 规范模板",
			Description: "企业命名规范的 client.id 示例（默认仍由显式 ClientID 兜底，可在高级选项中允许覆盖）",
			Items: []ExtraPropItem{
				{Key: "client.id", Value: "kafkaduo-prod-ops-01", Enabled: true, Note: "client.id 模板"},
			},
		},
		{
			ID:          "jaas-config",
			Name:        "JAAS 配置（sasl.jaas.config）",
			Description: "以 sasl.jaas.config 属性声明 SASL 认证；支持 PlainLoginModule 与 ScramLoginModule，请替换用户名和密码",
			Items: []ExtraPropItem{
				{
					Key:     "sasl.jaas.config",
					Value:   `org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="change-me";`,
					Enabled: true,
					Note:    "JAAS 配置（密码保存于 0600 凭据文件）",
				},
			},
		},
		{
			ID:          "compression",
			Name:        "发送压缩与确认",
			Description: "生产端压缩与 acks 示例，适合造数压测",
			Items: []ExtraPropItem{
				{Key: "compression.type", Value: "lz4", Enabled: true, Note: "发送端压缩"},
				{Key: "acks", Value: "all", Enabled: true, Note: "所有 ISR 确认"},
			},
		},
	}
}

// ParseExtraPropertiesJSON parses either a JSON object ({"k":"v"}) or an
// array of ExtraPropItem / {"key","value"} objects for batch editing.
func ParseExtraPropertiesJSON(raw string) ([]ExtraPropItem, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var items []ExtraPropItem
		if err := json.Unmarshal([]byte(trimmed), &items); err != nil {
			return nil, fmt.Errorf("解析扩展属性数组失败：%w", err)
		}
		for i := range items {
			items[i].Key = strings.TrimSpace(items[i].Key)
		}
		return items, nil
	}
	if strings.HasPrefix(trimmed, "{") {
		// Preserve order by decoding tokens one by one.
		dec := json.NewDecoder(strings.NewReader(trimmed))
		if _, err := dec.Token(); err != nil {
			return nil, fmt.Errorf("解析扩展属性对象失败：%w", err)
		}
		var items []ExtraPropItem
		for dec.More() {
			tok, err := dec.Token()
			if err != nil {
				return nil, fmt.Errorf("解析扩展属性对象失败：%w", err)
			}
			key, ok := tok.(string)
			if !ok {
				return nil, fmt.Errorf("扩展属性对象的键必须是字符串")
			}
			var val any
			if err := dec.Decode(&val); err != nil {
				return nil, fmt.Errorf("解析扩展属性 %q 的值失败：%w", key, err)
			}
			items = append(items, ExtraPropItem{Key: key, Value: stringifyJSONValue(val), Enabled: true})
		}
		return items, nil
	}
	return nil, fmt.Errorf("请粘贴 JSON 对象（{\"key\":\"value\"}）或 ExtraPropItem 数组")
}

func stringifyJSONValue(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case nil:
		return ""
	default:
		b, err := json.Marshal(x)
		if err != nil {
			return fmt.Sprint(x)
		}
		return string(b)
	}
}

// FormatExtraPropertiesJSON renders the items as a pretty JSON object,
// preserving row order and including only enabled rows.
func FormatExtraPropertiesJSON(items []ExtraPropItem) string {
	var b strings.Builder
	b.WriteString("{\n")
	n := 0
	for _, it := range items {
		if !it.Enabled || strings.TrimSpace(it.Key) == "" {
			continue
		}
		if n > 0 {
			b.WriteString(",\n")
		}
		kb, _ := json.Marshal(it.Key)
		vb, _ := json.Marshal(it.Value)
		b.WriteString("  ")
		b.Write(kb)
		b.WriteString(": ")
		b.Write(vb)
		n++
	}
	b.WriteString("\n}")
	return b.String()
}
