// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

// Package state holds KafkaDuo's application model as MyGo signals and wraps
// every network operation in a background goroutine that posts results back
// to the UI thread.
package state

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kgo"

	"mygo-kafkatool/biometric"
	"mygo-kafkatool/kafka"
	"mygo-kafkatool/storage"
)

// Connection states.
const (
	StatusIdle       = "idle"
	StatusConnecting = "connecting"
	StatusConnected  = "connected"
	StatusError      = "error"
)

// MaxFetchLimit is the largest single read-only preview batch. The fetch
// keeps candidates in memory before trimming to the global latest window.
const MaxFetchLimit = 100000

// Message detail tabs shown in the inspector.
const (
	DetailTabKey = iota
	DetailTabHeaders
	DetailTabMessage
)

// Message filter modes.
const (
	FilterKeyword = "keyword"
	FilterRegex   = "regex"
)

// Tab kinds.
const (
	TabBrokers    = "brokers"
	TabTopic      = "topic"
	TabGroups     = "groups"
	TabTopicsList = "topics-list"
	TabGroupsList = "groups-list"
	TabKSQLDB     = "ksqldb"
	TabACL        = "acl"
	TabReassign   = "reassign"
	TabLogDirs    = "logdirs"
)

// Topic sub-tabs (kept in sync with the UI segmented control).
const (
	SubTabPartitions = iota
	SubTabConfigs
	SubTabMessages
	SubTabSend
)

// ConnState is the runtime status of one saved profile.
type ConnState struct {
	Status    string
	Message   string
	CheckedAt time.Time
	Brokers   int
	Topics    int
}

// WorkspaceTab is one open tab in the main workspace.
type WorkspaceTab struct {
	ID        string
	Kind      string
	Title     string
	Topic     string
	ProfileID string
}

// HeaderRow is one editable header in the message composer.
type HeaderRow struct {
	ID    int
	Key   *ui.Signal[string]
	Value *ui.Signal[string]
}

// TopicData is the per-tab state of a topic workspace, kept in the model so
// switching tabs preserves fetched messages, selection and form drafts.
type TopicData struct {
	Topic string

	Partitions *ui.Signal[[]kafka.PartitionWatermark]
	Messages   *ui.Signal[[]kafka.MessageRecord]
	Loading    *ui.Signal[bool]
	Err        *ui.Signal[string]
	Fetched    *ui.Signal[bool]

	SelectedKey      *ui.Signal[string]
	SelectedMessages *ui.Set[string]
	MessageFilter    *ui.Signal[string]
	// PinnedColumns holds extra table columns extracted from message headers
	// or top-level JSON fields, configured per Topic tab.
	PinnedColumns *ui.Signal[[]kafka.MessageColumn]
	// FilterMode is FilterKeyword or FilterRegex. FilterErr holds the last
	// regex compile error so the UI can explain why the filter is inactive.
	FilterMode *ui.Signal[string]
	FilterErr  *ui.Signal[string]
	DecodeMode *ui.Signal[int]
	// DetailVisible toggles the whole message inspector panel, freeing vertical
	// space for the message table when hidden. DetailTab selects which of
	// Key / Headers / Message is shown inside the inspector.
	DetailVisible *ui.Signal[bool]
	DetailTab     *ui.Signal[int]
	// Detail finding: query highlights matches inside the selected message's
	// visible detail (Key / Headers / Message) and index chooses the current one.
	DetailFindQuery *ui.Signal[string]
	DetailFindIndex *ui.Signal[int]
	// Live tail: TailRunning reflects an active follow, TailErr its last error.
	// TailReceived counts every record received in the current or last tail
	// session while Messages keeps only the newest records within the left
	// "条数" limit. tailCancel/tailGen are runtime-only (not signals) used to
	// stop the background poll loop and discard posts from a previous session.
	TailRunning  *ui.Signal[bool]
	TailErr      *ui.Signal[string]
	TailReceived *ui.Signal[int]
	tailCancel   context.CancelFunc
	tailGen      int
	// SubTab: 0 partitions, 1 configs, 2 browse messages, 3 send.
	SubTab *ui.Signal[int]

	// Topic configuration state. Loaded lazily when the Configs sub-tab opens.
	Configs       *ui.Signal[[]kafka.TopicConfig]
	ConfigFilter  *ui.Signal[string]
	ConfigInputs  map[string]*ui.Signal[string]
	ConfigRemoved *ui.Signal[map[string]bool]
	ConfigEdit    *ui.Signal[string]
	ConfigLoading *ui.Signal[bool]
	ConfigLoaded  *ui.Signal[bool]
	ConfigErr     *ui.Signal[string]
	ConfigSaving  *ui.Signal[bool]
	ConfigResult  *ui.Signal[string]

	// Fetch form. FetchPartition is "" for every partition or a decimal
	// partition number; FetchStart is latest|earliest|offset|timestamp.
	FetchPartition *ui.Signal[string]
	FetchStart     *ui.Signal[string]
	FetchOffset    *ui.Signal[string]
	FetchTimestamp *ui.Signal[string]
	FetchLimit     *ui.Signal[string]

	// Composer form. SendPartition is "" for automatic or a decimal number;
	// encodings are text|json|hex|base64 (JSON is Value-only).
	SendPartition *ui.Signal[string]
	SendKey       *ui.Signal[string]
	SendKeyEnc    *ui.Signal[string]
	SendValue     *ui.Signal[string]
	SendValueEnc  *ui.Signal[string]
	SendCount     *ui.Signal[string]
	SendHeaders   *ui.Signal[[]HeaderRow]
	SendResult    *ui.Signal[string]
	Sending       *ui.Signal[bool]
	headerSeq     int

	// Unified fetch / scan progress: one bounded scan path serves every
	// preview, examining at most MaxFetchLimit (100000) records while keeping
	// retained payloads within the 48 MiB budget. ScanRunning is true while a
	// fetch runs, ScanProgress updates during the scan and ScanSummary
	// describes the last completed fetch (scanned / matched / kept counts and
	// truncation hints).
	ScanRunning  *ui.Signal[bool]
	ScanSummary  *ui.Signal[*kafka.ScanSummary]
	ScanProgress *ui.Signal[kafka.ScanProgress]
	scanCancel   context.CancelFunc
	scanGen      int

	// messagesBytes/messagesCount cache the retained payload estimate of the
	// Messages slice so the 15s memory scheduler tick does not rescan up to
	// 100k records per tab on the UI thread.
	messagesBytes    int64
	messagesCount    int
	messagesRevision int

	// Partition skew diagnosis (v0.1.5).
	SkewLoading *ui.Signal[bool]
	SkewReport  *ui.Signal[*kafka.PartitionSkewReport]
	SkewErr     *ui.Signal[string]
	skewGen     int

	// Topic visualization (v0.1.6): VizPrevTotal is the total message count
	// of the previous refresh (-1 when no baseline yet) used for the delta
	// KPI; VizSamples holds the bounded throughput samples of the active tab.
	VizPrevTotal *ui.Signal[int64]
	VizSamples   *ui.Signal[[]kafka.SamplePoint]

	// Disk-backed message window (v0.1.9): inactive tabs and older live-tail
	// records are kept in a private per-tab file so memory only holds the
	// active preview or the newest tail slice. All fields are runtime-only
	// and touched on the UI thread (the cache itself is mutex-protected for
	// the tail append goroutine).
	diskCache        *messageDiskCache
	tailWin          *messageWindow
	cacheTail        bool
	cacheFull        bool
	tailCacheApplied int64
}

// NewHeaderRow makes a header row with the given initial key/value.
func (d *TopicData) NewHeaderRow(key, value string) HeaderRow {
	d.headerSeq++
	return HeaderRow{ID: d.headerSeq, Key: ui.NewSignal(key), Value: ui.NewSignal(value)}
}

// GroupsData is the state of the consumer-groups tab.
type GroupsData struct {
	Groups        *ui.Signal[[]kafka.GroupSummary]
	GroupsProfile *ui.Signal[string]
	Loading       *ui.Signal[bool]
	Err           *ui.Signal[string]
	Loaded        *ui.Signal[bool]
	Filter        *ui.Signal[string]
	LagFilter     *ui.Signal[string]
	SelectedGroup *ui.Signal[string]
	Detail        *ui.Signal[*kafka.GroupDetail]
	DetailLoading *ui.Signal[bool]
	DetailErr     *ui.Signal[string]

	// Offset reset form. ResetMode is earliest|latest|offset|timestamp.
	ResetTopic      *ui.Signal[string]
	ResetPartitions *ui.Signal[string]
	ResetMode       *ui.Signal[string]
	ResetOffset     *ui.Signal[string]
	ResetTimestamp  *ui.Signal[string]
	ResetResult     *ui.Signal[[]kafka.ResetPartitionResult]
	Resetting       *ui.Signal[bool]
	// TargetInputs holds per-partition target offsets for precise per-partition
	// modification, keyed by PartitionTargetKey(topic, partition). Seeded from
	// the loaded detail and reset on every detail reload.
	TargetInputs map[string]*ui.Signal[string]

	// LagSnapshots keeps the most recently saved lag baseline per consumer
	// group; LagHistory keeps up to Preferences.EffectiveLagSnapshotKeep()
	// snapshots per group (oldest to newest) so write / consume rates and the
	// estimated catch-up time can be derived. Both are persisted to
	// lag_snapshots.json, so closing the app does not lose them.
	LagSnapshots *ui.Signal[map[string]*kafka.GroupLagSnapshot]
	LagHistory   *ui.Signal[map[string][]*kafka.GroupLagSnapshot]
	SnapshotOpen *ui.Signal[bool]

	// Heartbeat keeps an in-memory ring of recent total-lag / committed
	// samples per group so the UI can draw Lag/TPS sparklines without any
	// external metrics system. HeartbeatTick bumps on every recorded sample
	// so reactive views re-render.
	Heartbeat     *kafka.HeartbeatHistory
	HeartbeatTick *ui.Signal[int]

	// LagSelected is the table row key (topic-partition) highlighted by the
	// consumer visualization ranking; the lag table selects and scrolls to it.
	LagSelected *ui.Signal[string]

	detailSeq int
}

// AppState is the whole application model.
type AppState struct {
	Store *storage.Store

	Profiles        *ui.Signal[[]kafka.ClusterProfile]
	ActiveProfileID *ui.Signal[string]
	Prefs           *ui.Signal[storage.Preferences]
	SettingsOpen    *ui.Signal[bool]
	// GovernanceOpen shows the batch connection governance page in the
	// right-hand workspace (mutually exclusive with SettingsOpen).
	GovernanceOpen *ui.Signal[bool]
	// App lock: Locked replaces the workspace with the lock screen; AppLockSet
	// reports whether an app lock password is configured.
	Locked     *ui.Signal[bool]
	AppLockSet *ui.Signal[bool]
	// BiometricAvailable reports whether this device offers a biometric check
	// (Touch ID on macOS, Windows Hello on Windows) for the lock screen.
	BiometricAvailable *ui.Signal[bool]
	// BiometricBusy is true while the OS biometric prompt is showing.
	BiometricBusy  *ui.Signal[bool]
	UpdateToken    *ui.Signal[string]
	Update         *UpdateState
	autoCheckOnce  sync.Once
	autoBackupOnce sync.Once

	// BackupKey is the optional user-configured passphrase for post-quantum
	// encrypted backups (persisted in credentials.json). BackupLast /
	// BackupLastAt describe the most recent backup created in this session.
	BackupKey    *ui.Signal[string]
	BackupLast   *ui.Signal[string]
	BackupLastAt *ui.Signal[string]

	// KSQLHistory is the recent ksqlDB query history shared across profiles,
	// persisted to ksqldb_history.json.
	KSQLHistory   *ui.Signal[[]storage.KSQLHistoryEntry]
	ksqlHistoryMu sync.Mutex

	// Persisted lag snapshots keyed by profile ID -> group -> snapshots
	// (oldest to newest). Mirrors lag_snapshots.json.
	lagSnapshotsMu sync.Mutex
	lagSnapshots   map[string]map[string][]*kafka.GroupLagSnapshot

	ConnStates *ui.Signal[map[string]ConnState]

	Brokers       *ui.Signal[[]kafka.BrokerInfo]
	Topics        *ui.Signal[[]kafka.TopicSummary]
	TopicsLoading *ui.Signal[bool]
	TopicsError   *ui.Signal[string]
	TopicsProfile *ui.Signal[string]
	BrokersError  *ui.Signal[string]

	// Cluster health & resource monitoring for the active profile. The
	// per-profile source of truth lives in ProfileRuntime; these signals
	// mirror the active profile for the workspace views.
	Health        *ui.Signal[*kafka.ClusterHealth]
	HealthLoading *ui.Signal[bool]
	HealthError   *ui.Signal[string]
	healthMu      sync.Mutex

	// ControllerChange is written on the UI thread whenever a refresh
	// detects that a cluster's controller broker changed; the UI shell
	// watches it and posts a short notification.
	ControllerChange *ui.Signal[ControllerChange]
	controllerSeq    int

	// runtimes keeps each profile's brokers, topics, health and groups so
	// several connections can stay online and expanded at the same time.
	runtimes map[string]*ProfileRuntime

	Tabs        *ui.Signal[[]WorkspaceTab]
	ActiveTabID *ui.Signal[string]
	tabSeq      int
	// tabUseAt records the last activation order of each Topic tab so
	// opening beyond the per-connection limit evicts the least recently used
	// tab. It is runtime-only and cleaned when the tab's data is dropped.
	tabUseSeq int64
	tabUseAt  map[string]int64

	topicData    map[string]*TopicData
	groupsData   *GroupsData
	aclData      *ACLData
	logDirsData  *LogDirsData
	reassignData *ReassignData

	// viz keeps bounded per-connection visualization sample rings.
	viz *VizStore
	// memorySched is the WSClock multi-connection memory scheduler.
	memorySched *MemoryScheduler
	// cacheRoot is a private temp directory used for per-tab message caches
	// when no persisted Store is configured (tests / zero-value states), and
	// cacheKey is a random per-process AES-256 key that never leaves memory.
	cacheRoot string
	cacheKey  []byte

	// FolderStates reports running folder batch-connect jobs keyed by folder
	// path. Updated on the UI thread so the sidebar can show progress and a
	// cancel action without polling.
	FolderStates *ui.Signal[map[string]FolderConnectProgress]

	// BatchCheck drives the batch connectivity check dialog: progress
	// counters and per-connection results, both written on the UI thread.
	BatchCheck *BatchCheckState

	// CreateTopicOpen is the shared create-topic dialog open state, triggered
	// from the cluster overview Topics area (and the sidebar shortcut).
	CreateTopicOpen *ui.Signal[bool]

	// Process monitor and one-click memory release signals shown in the
	// bottom status bar. Updated on the UI thread at a low frequency with
	// throttled writes so the rest of the workspace is not re-rendered.
	ProcessCPU        *ui.Signal[float64]
	ProcessMem        *ui.Signal[int64]
	MemoryReleaseBusy *ui.Signal[bool]
	MemoryReleaseNote *ui.Signal[string]
	processSampler    *ProcessSampler
	procLastCPU       float64
	procLastMem       int64
	procLastEmitAt    time.Time
	memoryReleaseAt   time.Time

	// Debug collects runtime diagnostics when debug mode is enabled.
	Debug *DebugLog
	// Audit is the append-only local ledger of cluster write operations.
	Audit *AuditLedger

	// LoadErr reports a fatal problem loading the config files.
	LoadErr *ui.Signal[string]

	folderConnect folderConnectRegistry
}

// New builds the app state from the given store, loading persisted data.
func New(store *storage.Store) *AppState {
	st := &AppState{
		Store:              store,
		Profiles:           ui.NewSignalFunc([]kafka.ClusterProfile{}, nil),
		ActiveProfileID:    ui.NewSignal(""),
		Prefs:              ui.NewSignalFunc(storage.Preferences{LastTopic: map[string]string{}}, nil),
		SettingsOpen:       ui.NewSignal(false),
		GovernanceOpen:     ui.NewSignal(false),
		Locked:             ui.NewSignal(false),
		AppLockSet:         ui.NewSignal(false),
		BiometricAvailable: ui.NewSignal(biometric.Available() != biometric.KindNone),
		BiometricBusy:      ui.NewSignal(false),
		UpdateToken:        ui.NewSignal(""),
		Update:             newUpdateState(),
		BackupKey:          ui.NewSignal(""),
		BackupLast:         ui.NewSignal(""),
		BackupLastAt:       ui.NewSignal(""),
		FolderStates:       ui.NewSignalFunc(map[string]FolderConnectProgress{}, maps.Equal),
		BatchCheck:         newBatchCheckState(),
		CreateTopicOpen:    ui.NewSignal(false),
		ProcessCPU:         ui.NewSignal(0.0),
		ProcessMem:         ui.NewSignal(int64(0)),
		MemoryReleaseBusy:  ui.NewSignal(false),
		MemoryReleaseNote:  ui.NewSignal(""),
		processSampler:     NewProcessSampler(),
		KSQLHistory:        ui.NewSignalFunc([]storage.KSQLHistoryEntry{}, nil),
		ConnStates:         ui.NewSignalFunc(map[string]ConnState{}, maps.Equal),
		Brokers:            ui.NewSignalFunc([]kafka.BrokerInfo{}, nil),
		Topics:             ui.NewSignalFunc([]kafka.TopicSummary{}, nil),
		TopicsLoading:      ui.NewSignal(false),
		TopicsError:        ui.NewSignal(""),
		TopicsProfile:      ui.NewSignal(""),
		BrokersError:       ui.NewSignal(""),
		Health:             ui.NewSignal[*kafka.ClusterHealth](nil),
		HealthLoading:      ui.NewSignal(false),
		HealthError:        ui.NewSignal(""),
		ControllerChange:   ui.NewSignalFunc(ControllerChange{}, func(a, b ControllerChange) bool { return a.Seq == b.Seq }),
		Tabs:               ui.NewSignalFunc([]WorkspaceTab{}, slices.Equal),
		ActiveTabID:        ui.NewSignal(""),
		LoadErr:            ui.NewSignal(""),
		topicData:          map[string]*TopicData{},
		runtimes:           map[string]*ProfileRuntime{},
		viz:                NewVizStore(VizRingCapacity),
		memorySched:        NewMemoryScheduler(MemorySchedulerOptions{}),
	}
	st.groupsData = newGroupsData()
	st.aclData = newACLData()
	st.logDirsData = newLogDirsData()
	st.reassignData = newReassignData()
	debugDir := ""
	if store != nil {
		debugDir = store.Dir
	}
	st.Debug = newDebugLog(debugDir)
	st.Audit = newAuditLedger(debugDir)
	kafka.SetDebugLogger(func(category, format string, args ...any) {
		if st.Debug != nil {
			st.Debug.LogfQuiet("kafka/"+category, format, args...)
		}
	})
	if store == nil {
		return st
	}
	cleanupStaleMessageCaches(store.Dir)
	data, err := store.Load()
	if err != nil {
		st.LoadErr.Set(err.Error())
		return st
	}
	profiles := make([]kafka.ClusterProfile, len(data.Profiles))
	for i, p := range data.Profiles {
		p.Normalize()
		// Legacy/deep folder paths are truncated to the 3-level limit on load.
		p.Folder = NormalizeFolderPathLenient(p.Folder)
		profiles[i] = p
	}
	st.Profiles.Set(profiles)
	prefs := data.Preferences
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	// Loaded preferences may predate the 3-level / 2000-folder limits: sanitize
	// so the sidebar tree stays bounded.
	prefs.ConnectionFolders = SanitizeFolderSet(prefs.ConnectionFolders)
	st.Prefs.Set(prefs)
	if st.Debug != nil {
		st.Debug.SetRetentionDays(prefs.EffectiveLogRetentionDays())
	}
	st.UpdateToken.Set(data.UpdateToken)
	st.BackupKey.Set(data.BackupKey)
	st.AppLockSet.Set(data.AppLockSalt != "" && data.AppLockHash != "")
	if hist, herr := store.LoadKSQLHistory(); herr == nil && len(hist) > 0 {
		st.KSQLHistory.Set(hist)
	}
	if snaps, serr := store.LoadLagSnapshots(); serr == nil && snaps != nil {
		st.lagSnapshots = snaps
	}
	if prefs.ActiveProfileID != "" {
		for _, p := range profiles {
			if p.ID == prefs.ActiveProfileID {
				st.ActiveProfileID.Set(prefs.ActiveProfileID)
				break
			}
		}
	}
	if prefs.DebugMode {
		st.Debug.Enabled.Set(true)
		st.Debug.SetEnabled(true)
		st.logStartup()
	}
	return st
}

func newGroupsData() *GroupsData {
	return &GroupsData{
		Groups:          ui.NewSignalFunc([]kafka.GroupSummary{}, slices.Equal),
		GroupsProfile:   ui.NewSignal(""),
		Loading:         ui.NewSignal(false),
		Err:             ui.NewSignal(""),
		Loaded:          ui.NewSignal(false),
		Filter:          ui.NewSignal(""),
		LagFilter:       ui.NewSignal(""),
		SelectedGroup:   ui.NewSignal(""),
		Detail:          ui.NewSignal[*kafka.GroupDetail](nil),
		DetailLoading:   ui.NewSignal(false),
		DetailErr:       ui.NewSignal(""),
		ResetTopic:      ui.NewSignal(""),
		ResetPartitions: ui.NewSignal(""),
		ResetMode:       ui.NewSignal(string(kafka.ResetEarliest)),
		ResetOffset:     ui.NewSignal(""),
		ResetTimestamp:  ui.NewSignal(""),
		ResetResult:     ui.NewSignalFunc([]kafka.ResetPartitionResult{}, slices.Equal),
		Resetting:       ui.NewSignal(false),
		TargetInputs:    map[string]*ui.Signal[string]{},
		LagSnapshots:    ui.NewSignalFunc[map[string]*kafka.GroupLagSnapshot](nil, nil),
		LagHistory:      ui.NewSignalFunc[map[string][]*kafka.GroupLagSnapshot](nil, nil),
		SnapshotOpen:    ui.NewSignal(false),
		Heartbeat:       kafka.NewHeartbeatHistory(),
		HeartbeatTick:   ui.NewSignal(0),
		LagSelected:     ui.NewSignal(""),
	}
}

// PartitionTargetKey builds the lookup key of a per-partition target input.
func PartitionTargetKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

// ProfileRuntime is the cluster data of one saved connection. Each profile
// gets its own runtime so multiple connections can be online at once: the
// sidebar tree of every connected profile reads its own brokers, topics and
// groups, while the legacy view signals mirror whichever profile is active.
type ProfileRuntime struct {
	Brokers       *ui.Signal[[]kafka.BrokerInfo]
	BrokersError  *ui.Signal[string]
	Topics        *ui.Signal[[]kafka.TopicSummary]
	TopicsLoading *ui.Signal[bool]
	TopicsError   *ui.Signal[string]
	TopicsLoaded  *ui.Signal[bool]
	Health        *ui.Signal[*kafka.ClusterHealth]
	HealthLoading *ui.Signal[bool]
	HealthError   *ui.Signal[string]
	Groups        *GroupsData
	KSQL          *KSQLDBRuntime
	ACL           *ACLData
	LogDirs       *LogDirsData
	Reassign      *ReassignData

	// TopicHealthFilter is the shared Topic anomaly filter of this profile
	// ("" = all topics, or one kafka.TopicAnomaly* kind).
	TopicHealthFilter *ui.Signal[string]
	// SelectedTopics holds the checked Topic names in the all-Topics list for
	// bulk XLSX export. It survives switching workspace tabs for the profile.
	SelectedTopics *ui.Set[string]
	// SelectedGroups holds the checked consumer-group IDs in the all-groups
	// list for bulk XLSX export, isolated per profile runtime.
	SelectedGroups *ui.Set[string]
	// TopicLifecycle holds the latest read-only lifecycle diagnostics
	// (empty / cold / replication deviation / cleanup policy issues) of this
	// profile's user topics.
	TopicLifecycle        *ui.Signal[map[string]kafka.TopicLifecycle]
	TopicLifecycleLoading *ui.Signal[bool]
	TopicLifecycleErr     *ui.Signal[string]

	// lastController / hasController track the last observed controller
	// broker of this connection for change detection. The first observation
	// only seeds the baseline.
	lastController int32
	hasController  bool

	// ctx/cancel scope every background task of this connection. Each
	// profile owns its own context, so disconnecting, reconnecting or
	// deleting one cluster cancels only that cluster's in-flight work and
	// never touches tasks or resources of another online connection.
	ctx    context.Context
	cancel context.CancelFunc

	healthGen   int
	metricsPrev *kafka.MetricsPrev

	// clientPool holds the warmed session client reused by previews / scans
	// and by metadata/admin calls. sessionTarget remembers how the session
	// was resolved (bootstrap + optional ZK discovery) for helpers that need
	// provenance without re-running discovery on every refresh.
	clientPool    sessionClientPool
	sessionTarget *kafka.ResolvedTarget
}

func newProfileRuntime() *ProfileRuntime {
	ctx, cancel := context.WithCancel(context.Background())
	return &ProfileRuntime{
		Brokers:               ui.NewSignalFunc([]kafka.BrokerInfo{}, nil),
		BrokersError:          ui.NewSignal(""),
		Topics:                ui.NewSignalFunc([]kafka.TopicSummary{}, nil),
		TopicsLoading:         ui.NewSignal(false),
		TopicsError:           ui.NewSignal(""),
		TopicsLoaded:          ui.NewSignal(false),
		Health:                ui.NewSignal[*kafka.ClusterHealth](nil),
		HealthLoading:         ui.NewSignal(false),
		HealthError:           ui.NewSignal(""),
		Groups:                newGroupsData(),
		KSQL:                  newKSQLDBRuntime(),
		ACL:                   newACLData(),
		LogDirs:               newLogDirsData(),
		Reassign:              newReassignData(),
		TopicHealthFilter:     ui.NewSignal(""),
		SelectedTopics:        ui.NewSet[string](),
		SelectedGroups:        ui.NewSet[string](),
		TopicLifecycle:        ui.NewSignalFunc(map[string]kafka.TopicLifecycle{}, maps.Equal),
		TopicLifecycleLoading: ui.NewSignal(false),
		TopicLifecycleErr:     ui.NewSignal(""),
		ctx:                   ctx,
		cancel:                cancel,
	}
}

// AllocatedRuntimeCount reports how many per-profile runtimes are currently
// materialized. Idle connections in the sidebar do not allocate one until
// they are connected or a profile-specific view first needs runtime data.
func (s *AppState) AllocatedRuntimeCount() int {
	return len(s.runtimes)
}

// Runtime returns the per-profile runtime, creating it on first use.
func (s *AppState) Runtime(id string) *ProfileRuntime {
	if s.runtimes == nil {
		s.runtimes = map[string]*ProfileRuntime{}
	}
	if rt, ok := s.runtimes[id]; ok {
		return rt
	}
	rt := newProfileRuntime()
	s.runtimes[id] = rt
	return rt
}

// dropRuntime discards a profile's runtime data and invalidates in-flight
// health refreshes of that profile.
func (s *AppState) dropRuntime(id string) {
	s.VizStore().ClearCluster(id)
	if rt, ok := s.runtimes[id]; ok {
		if rt.KSQL != nil {
			rt.KSQL.stop()
		}
		if rt.cancel != nil {
			rt.cancel()
		}
		rt.clientPool.endSession()
		rt.sessionTarget = nil
		s.healthMu.Lock()
		rt.healthGen++
		s.healthMu.Unlock()
		delete(s.runtimes, id)
	}
}

// resetProfileContext cancels every background task currently bound to one
// profile and installs a fresh task context for its next session. Other
// profiles keep their own contexts untouched.
func (s *AppState) resetProfileContext(id string) {
	rt := s.Runtime(id)
	if rt.cancel != nil {
		rt.cancel()
	}
	rt.ctx, rt.cancel = context.WithCancel(context.Background())
	// Retire the previous session's warmed client; a failed reconnect must not
	// leave the old client (sockets/goroutines) alive, and a new connect seeds
	// a fresh generation.
	rt.clientPool.endSession()
	rt.sessionTarget = nil
	// Callbacks of cancelled tails/work operations are discarded, so release
	// their scheduler pins here to avoid keeping the connection pinned.
	s.MemoryScheduler().ClearPinsPrefix(id, MemoryPinTailPrefix)
	s.MemoryScheduler().ClearPinsPrefix(id, MemoryPinWorkPrefix)
}

// resetRuntime clears a profile's runtime data in place, keeping the same
// signal instances so sidebar bindings and view closures stay subscribed
// across disconnect/reconnect cycles.
func (s *AppState) resetRuntime(id string) {
	s.VizStore().ClearCluster(id)
	rt, ok := s.runtimes[id]
	if !ok {
		return
	}
	s.healthMu.Lock()
	rt.healthGen++
	rt.metricsPrev = nil
	s.healthMu.Unlock()
	// End the old session's background tasks and give the profile a fresh
	// context; other profiles' tasks are unaffected.
	if rt.cancel != nil {
		rt.cancel()
	}
	rt.clientPool.endSession()
	rt.sessionTarget = nil
	rt.ctx, rt.cancel = context.WithCancel(context.Background())
	rt.Brokers.Set(nil)
	rt.BrokersError.Set("")
	rt.Topics.Set(nil)
	rt.TopicsLoading.Set(false)
	rt.TopicsError.Set("")
	rt.TopicsLoaded.Set(false)
	rt.Health.Set(nil)
	rt.HealthLoading.Set(false)
	rt.HealthError.Set("")
	resetGroupsData(rt.Groups)
	if rt.KSQL != nil {
		resetKSQLRuntime(rt.KSQL)
	}
	if rt.ACL != nil {
		resetACLData(rt.ACL)
	}
	if rt.LogDirs != nil {
		resetLogDirsData(rt.LogDirs)
	}
	if rt.Reassign != nil {
		resetReassignData(rt.Reassign)
	}
	if rt.TopicHealthFilter != nil {
		rt.TopicHealthFilter.Set("")
	}
	if rt.SelectedTopics != nil {
		rt.SelectedTopics.Clear()
	}
	if rt.SelectedGroups != nil {
		rt.SelectedGroups.Clear()
	}
	if rt.TopicLifecycle != nil {
		rt.TopicLifecycle.Set(map[string]kafka.TopicLifecycle{})
	}
	if rt.TopicLifecycleLoading != nil {
		rt.TopicLifecycleLoading.Set(false)
	}
	if rt.TopicLifecycleErr != nil {
		rt.TopicLifecycleErr.Set("")
	}
	rt.lastController = 0
	rt.hasController = false
}

// resetGroupsData clears a GroupsData in place.
func resetGroupsData(gd *GroupsData) {
	if gd == nil {
		return
	}
	gd.detailSeq++
	gd.Groups.Set([]kafka.GroupSummary{})
	gd.GroupsProfile.Set("")
	gd.Loading.Set(false)
	gd.Err.Set("")
	gd.Loaded.Set(false)
	gd.Filter.Set("")
	gd.LagFilter.Set("")
	gd.SelectedGroup.Set("")
	gd.Detail.Set(nil)
	gd.DetailLoading.Set(false)
	gd.DetailErr.Set("")
	gd.ResetTopic.Set("")
	gd.ResetPartitions.Set("")
	gd.ResetMode.Set(string(kafka.ResetEarliest))
	gd.ResetOffset.Set("")
	gd.ResetTimestamp.Set("")
	gd.ResetResult.Set(nil)
	gd.Resetting.Set(false)
	gd.TargetInputs = map[string]*ui.Signal[string]{}
	gd.LagSnapshots.Set(nil)
	gd.LagHistory.Set(nil)
	gd.SnapshotOpen.Set(false)
	if gd.Heartbeat != nil {
		gd.Heartbeat.Reset()
	}
	if gd.HeartbeatTick != nil {
		gd.HeartbeatTick.Set(0)
	}
	if gd.LagSelected != nil {
		gd.LagSelected.Set("")
	}
}

// syncActiveView mirrors the active profile's runtime into the view signals
// read by the workspace (cluster overview, topic and group tabs). An empty id
// clears the view.
func (s *AppState) syncActiveView(id string) {
	if id == "" {
		s.Brokers.Set(nil)
		s.BrokersError.Set("")
		s.Topics.Set(nil)
		s.TopicsLoading.Set(false)
		s.TopicsError.Set("")
		s.TopicsProfile.Set("")
		s.Health.Set(nil)
		s.HealthLoading.Set(false)
		s.HealthError.Set("")
		return
	}
	rt := s.Runtime(id)
	s.Brokers.Set(rt.Brokers.Peek())
	s.BrokersError.Set(rt.BrokersError.Peek())
	s.Topics.Set(rt.Topics.Peek())
	s.TopicsLoading.Set(rt.TopicsLoading.Peek())
	s.TopicsError.Set(rt.TopicsError.Peek())
	if rt.TopicsLoaded.Peek() {
		s.TopicsProfile.Set(id)
	} else {
		s.TopicsProfile.Set("")
	}
	s.Health.Set(rt.Health.Peek())
	s.HealthLoading.Set(rt.HealthLoading.Peek())
	s.HealthError.Set(rt.HealthError.Peek())
}

// clearActiveView resets the active-profile view signals after a disconnect
// or delete.
func (s *AppState) clearActiveView() {
	s.syncActiveView("")
	s.groupsData = newGroupsData()
}

// connectedProfile returns the profile with the given ID only when its
// session is live.
func (s *AppState) connectedProfile(id string) (kafka.ClusterProfile, bool) {
	p, ok := s.Profile(id)
	if !ok || s.ConnStateOf(id).Status != StatusConnected {
		return kafka.ClusterProfile{}, false
	}
	return p, true
}

// ActiveProfileSnapshot returns the selected profile without registering
// signal reads. Use it for static view decisions (read-only / environment
// guards) inside one-shot view bodies.
func (s *AppState) ActiveProfileSnapshot() (kafka.ClusterProfile, bool) {
	id := s.ActiveProfileID.Peek()
	for _, p := range s.Profiles.Peek() {
		if p.ID == id {
			return p, true
		}
	}
	return kafka.ClusterProfile{}, false
}

// writeBlocked enforces the read-only guard for a mutating operation. When the
// profile is read-only it shows an error toast (if c is non-nil) and reports
// true so the caller can stop before touching the cluster.
func (s *AppState) writeBlocked(c *ui.Context, p kafka.ClusterProfile, op kafka.WriteOp) bool {
	if err := p.GuardWrite(op); err != nil {
		s.auditWrite(p, string(op), "operation", kafka.WriteOpLabel(op), AuditResultDenied, "read-only guard", err)
		s.Debugf("guard", tr("只读模式阻止写操作：连接=%s 操作=%s"), p.Name, kafka.WriteOpLabel(op))
		if c != nil {
			c.AddToast(ui.Toast{
				Title:       tr("只读模式已开启"),
				Description: fmt.Sprintf(tr("连接“%s”已开启只读模式，已阻止：%s"), p.Name, tr(kafka.WriteOpLabel(op))),
				Type:        "error",
			})
		}
		return true
	}
	return false
}

// Groups returns the consumer-group tab state of the active profile, creating
// it once. Without an active profile it returns a shared fallback instance.
func (s *AppState) Groups() *GroupsData {
	id := s.ActiveProfileID.Peek()
	if id == "" {
		if s.groupsData == nil {
			s.groupsData = newGroupsData()
		}
		return s.groupsData
	}
	return s.Runtime(id).Groups
}

// GroupsFor returns the consumer-group state of one explicit profile, falling
// back to the active profile only when profileID is empty. Views bound to a
// tab must use this instead of Groups so a profile switch cannot mix data.
func (s *AppState) GroupsFor(profileID string) *GroupsData {
	if strings.TrimSpace(profileID) == "" {
		return s.Groups()
	}
	return s.Runtime(profileID).Groups
}

// TopicDataFor returns (creating on first use) the state of a topic tab.
func (s *AppState) TopicDataFor(tabID, topic string) *TopicData {
	if s.topicData == nil {
		s.topicData = map[string]*TopicData{}
	}
	if d, ok := s.topicData[tabID]; ok {
		return d
	}
	prefs := s.Prefs.Peek()
	pinnedKey := ""
	if tab, ok := s.TabByID(tabID); ok {
		pinnedKey = PinnedColumnsPreferenceKey(tab.ProfileID, topic)
	}
	pinned := append([]kafka.MessageColumn(nil), prefs.PinnedMessageColumns[pinnedKey]...)
	d := &TopicData{
		Topic:            topic,
		Partitions:       ui.NewSignalFunc([]kafka.PartitionWatermark{}, nil),
		Messages:         ui.NewSignalFunc([]kafka.MessageRecord{}, nil),
		Loading:          ui.NewSignal(false),
		Err:              ui.NewSignal(""),
		Fetched:          ui.NewSignal(false),
		SelectedKey:      ui.NewSignal(""),
		SelectedMessages: ui.NewSet[string](),
		MessageFilter:    ui.NewSignal(""),
		PinnedColumns:    ui.NewSignalFunc(pinned, nil),
		FilterMode:       ui.NewSignal(prefs.EffectiveFilterMode()),
		FilterErr:        ui.NewSignal(""),
		DecodeMode:       ui.NewSignal(DecodeModeIndex(prefs.EffectiveDecodeMode())),
		DetailVisible:    ui.NewSignal(!prefs.HideDetailByDefault),
		DetailTab:        ui.NewSignal(DetailTabMessage),
		DetailFindQuery:  ui.NewSignal(""),
		DetailFindIndex:  ui.NewSignal(0),
		TailRunning:      ui.NewSignal(false),
		TailErr:          ui.NewSignal(""),
		TailReceived:     ui.NewSignal(0),
		SubTab:           ui.NewSignal(0),
		Configs:          ui.NewSignalFunc([]kafka.TopicConfig{}, nil),
		ConfigFilter:     ui.NewSignal(""),
		ConfigInputs:     map[string]*ui.Signal[string]{},
		ConfigRemoved:    ui.NewSignalFunc(map[string]bool{}, maps.Equal),
		ConfigEdit:       ui.NewSignal(""),
		ConfigLoading:    ui.NewSignal(false),
		ConfigLoaded:     ui.NewSignal(false),
		ConfigErr:        ui.NewSignal(""),
		ConfigSaving:     ui.NewSignal(false),
		ConfigResult:     ui.NewSignal(""),
		FetchPartition:   ui.NewSignal(""),
		FetchStart:       ui.NewSignal(prefs.EffectiveFetchStart()),
		FetchOffset:      ui.NewSignal(""),
		FetchTimestamp:   ui.NewSignal(""),
		FetchLimit:       ui.NewSignal(strconv.Itoa(prefs.EffectiveFetchLimit())),
		SendPartition:    ui.NewSignal(""),
		SendKey:          ui.NewSignal(""),
		SendKeyEnc:       ui.NewSignal(string(kafka.EncodingText)),
		SendValue:        ui.NewSignal(""),
		SendValueEnc:     ui.NewSignal(string(kafka.EncodingText)),
		SendCount:        ui.NewSignal("1"),
		SendHeaders:      ui.NewSignalFunc([]HeaderRow{}, nil),
		SendResult:       ui.NewSignal(""),
		Sending:          ui.NewSignal(false),
		ScanRunning:      ui.NewSignal(false),
		ScanSummary:      ui.NewSignal[*kafka.ScanSummary](nil),
		ScanProgress:     ui.NewSignal(kafka.ScanProgress{}),
		SkewLoading:      ui.NewSignal(false),
		SkewReport:       ui.NewSignal[*kafka.PartitionSkewReport](nil),
		SkewErr:          ui.NewSignal(""),
		VizPrevTotal:     ui.NewSignal(int64(-1)),
		VizSamples:       ui.NewSignalFunc([]kafka.SamplePoint{}, nil),
	}
	s.topicData[tabID] = d
	return d
}

// DropTopicData removes the cached state of a closed tab and releases its
// payload references so a closed tab never keeps fetched messages, configs or
// visualization samples alive.
func (s *AppState) DropTopicData(tabID string) {
	released := int64(0)
	if d, ok := s.topicData[tabID]; ok {
		if d.TailRunning.Peek() || d.tailCancel != nil {
			s.StopTail(tabID)
		}
		if d.ScanRunning.Peek() || d.scanCancel != nil {
			s.StopScan(tabID)
			d.scanCancel = nil
			// Invalidate the pending completion post so a closed tab's scan
			// result is discarded as soon as it finishes.
			d.scanGen++
			// The completion handler will not run for this generation, so
			// clear the in-flight flags here instead of leaving them true on
			// the dropped tab state.
			d.Loading.Set(false)
			d.ScanRunning.Set(false)
		}
		d.skewGen++
		released += topicRetainedBytes(d)
		s.closeTopicDiskCache(d)
		setTopicMessagesKnown(d, nil, 0)
		d.ScanSummary.Set(nil)
		d.Configs.Set(nil)
		d.ConfigInputs = map[string]*ui.Signal[string]{}
		d.VizSamples.Set(nil)
	}
	if tab, ok := s.TabByID(tabID); ok && tab.Kind == TabTopic {
		s.pauseTopicViz(tabID, tab.ProfileID, tab.Topic)
	}
	delete(s.topicData, tabID)
	delete(s.tabUseAt, tabID)
	MaybeScheduleMemoryTrim(released)
}

// touchTabUse marks a Topic tab as the most recently activated.
func (s *AppState) touchTabUse(tabID string) {
	s.tabUseSeq++
	if s.tabUseAt == nil {
		s.tabUseAt = map[string]int64{}
	}
	s.tabUseAt[tabID] = s.tabUseSeq
}

// messagesRetainedBytes estimates the payload bytes held by a message slice.
func messagesRetainedBytes(msgs []kafka.MessageRecord) int64 {
	var total int64
	for i := range msgs {
		total += int64(kafka.MessageRetainedBytes(msgs[i]))
	}
	return total
}

// setTopicMessagesKnown replaces a tab's message window and records its
// already-computed retained-byte estimate so footprint checks stay O(1).
func setTopicMessagesKnown(d *TopicData, msgs []kafka.MessageRecord, bytes int64) {
	if d == nil || d.Messages == nil {
		return
	}
	if len(msgs) == 0 {
		bytes = 0
	}
	d.messagesBytes = bytes
	d.messagesCount = len(msgs)
	d.messagesRevision++
	d.Messages.Set(msgs)
}

// MessagesRevision returns a monotonic counter bumped whenever the message
// window is replaced, so asynchronous views can tell a new snapshot from the
// previous one even when its length is unchanged.
func (d *TopicData) MessagesRevision() int {
	if d == nil {
		return 0
	}
	return d.messagesRevision
}

// topicRetainedBytes returns the cached retained-byte estimate of a tab's
// message window, recomputing only when the slice was written directly (tests
// or legacy paths) so its length no longer matches the cache.
func topicRetainedBytes(d *TopicData) int64 {
	if d == nil || d.Messages == nil {
		return 0
	}
	msgs := d.Messages.Peek()
	if len(msgs) == 0 {
		return 0
	}
	if d.messagesCount == len(msgs) && d.messagesBytes > 0 {
		return d.messagesBytes
	}
	return messagesRetainedBytes(msgs)
}

// RunAsync runs fn on a goroutine with a timeout and posts its result to
// onDone on the UI thread. c must be captured on the UI thread before the
// call (in a view or handler).
func RunAsync[T any](c *ui.Context, timeout time.Duration, fn func(ctx context.Context) (T, error), onDone func(T, error)) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		v, err := fn(ctx)
		c.Post(func() { onDone(v, err) })
	}()
}

// RunProfileAsync runs fn on its own goroutine with a timeout, but derives its
// context from the given profile's runtime context. Disconnecting,
// reconnecting or deleting that profile cancels its in-flight tasks and
// discards their results; tasks of other profiles are never affected. Use
// this instead of RunAsync for anything that talks to one cluster.
func (s *AppState) RunProfileAsync[T any](c *ui.Context, profileID string, timeout time.Duration, fn func(ctx context.Context) (T, error), onDone func(T, error)) {
	s.RunProfileAsyncWithDrop(c, profileID, timeout, fn, onDone, nil)
}

// RunProfileAsyncWithDrop is RunProfileAsync with an optional cleanup callback
// for results discarded because the profile session ended before they could
// be delivered (for example a freshly built Kafka client on connect). The
// cleanup runs on the background goroutine or as the posted callback is
// skipped, exactly once.
func (s *AppState) RunProfileAsyncWithDrop[T any](c *ui.Context, profileID string, timeout time.Duration, fn func(ctx context.Context) (T, error), onDone func(T, error), onDrop func(T)) {
	parent := s.Runtime(profileID).ctx
	if parent == nil {
		parent = context.Background()
	}
	go func() {
		ctx, cancel := context.WithTimeout(parent, timeout)
		defer cancel()
		v, err := fn(ctx)
		// The profile session ended while the task was in flight (for example
		// the user disconnected): drop the result without queueing a closure
		// that would keep it alive on the UI thread, and release any owned
		// resources (such as a warmed Kafka client).
		if parent.Err() != nil {
			if onDrop != nil {
				onDrop(v)
			}
			return
		}
		c.Post(func() {
			if parent.Err() != nil {
				if onDrop != nil {
					onDrop(v)
				}
				return
			}
			onDone(v, err)
		})
	}()
}

// Profile returns the profile with the given ID.
func (s *AppState) Profile(id string) (kafka.ClusterProfile, bool) {
	for _, p := range s.Profiles.Peek() {
		if p.ID == id {
			return p, true
		}
	}
	return kafka.ClusterProfile{}, false
}

// ActiveProfile returns the selected profile, if any. It reads through Get so
// bindings and Dynamic scopes follow the selection and profile edits.
func (s *AppState) ActiveProfile() (kafka.ClusterProfile, bool) {
	id := s.ActiveProfileID.Get()
	for _, p := range s.Profiles.Get() {
		if p.ID == id {
			return p, true
		}
	}
	return kafka.ClusterProfile{}, false
}

// connectedActiveProfile returns the selected profile only when its session is
// live. Opening tabs, fetching and refreshing require a connected cluster;
// after a disconnect the saved profile stays selected but read-only.
func (s *AppState) connectedActiveProfile() (kafka.ClusterProfile, bool) {
	p, ok := s.ActiveProfile()
	if !ok || s.ConnStateOf(p.ID).Status != StatusConnected {
		return kafka.ClusterProfile{}, false
	}
	return p, true
}

// ProfileBusy reports whether a profile has a live session (connecting or
// connected). Editing, duplicating or deleting a saved connection is only
// allowed while it is disconnected.
func (s *AppState) ProfileBusy(id string) bool {
	st := s.ConnStates.Peek()[id]
	return st.Status == StatusConnected || st.Status == StatusConnecting
}

// ConnStateOf returns the runtime state of a profile. It reads through Get so
// bindings that call it follow connection changes; handlers are untracked.
func (s *AppState) ConnStateOf(id string) ConnState {
	if st, ok := s.ConnStates.Get()[id]; ok {
		return st
	}
	return ConnState{Status: StatusIdle}
}

func (s *AppState) setConnState(id string, st ConnState) {
	m := maps.Clone(s.ConnStates.Peek())
	if m == nil {
		m = map[string]ConnState{}
	}
	m[id] = st
	s.ConnStates.Set(m)
}

// SaveProfiles persists the profile list and shows a toast on failure.
func (s *AppState) SaveProfiles(c *ui.Context) {
	if s.Store == nil {
		return
	}
	if err := s.Store.SaveProfiles(s.Profiles.Peek()); err != nil {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("保存连接失败"), Description: err.Error(), Type: "error"})
		}
	}
}

// SavePrefs persists preferences, reporting failures once.
func (s *AppState) SavePrefs(c *ui.Context) {
	if s.Store == nil {
		return
	}
	if err := s.Store.SavePreferences(s.Prefs.Peek()); err != nil {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("保存偏好失败"), Description: err.Error(), Type: "error"})
		}
	}
}

// SetActiveProfile selects a profile, mirrors its runtime into the workspace
// view signals and persists the choice.
func (s *AppState) SetActiveProfile(c *ui.Context, id string) {
	if prev := s.ActiveProfileID.Peek(); prev != "" && prev != id {
		s.MemoryScheduler().Unpin(prev, MemoryPinSelected)
	}
	s.ActiveProfileID.Set(id)
	s.syncActiveView(id)
	if id != "" {
		s.rehydrateProfileMemory(c, id)
		s.MemoryScheduler().Pin(id, MemoryPinSelected)
	}
	prefs := s.Prefs.Peek()
	prefs.ActiveProfileID = id
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}

// ActivateProfile switches the active profile to a connected connection so
// the workspace can open its tabs. Disconnected profiles are ignored.
func (s *AppState) ActivateProfile(c *ui.Context, id string) {
	if id == "" || s.ActiveProfileID.Peek() == id {
		return
	}
	if _, ok := s.connectedProfile(id); !ok {
		return
	}
	s.SetActiveProfile(c, id)
}

// SelectTab focuses a workspace tab and, when it belongs to another connected
// profile, switches the active profile so the views render that cluster.
func (s *AppState) SelectTab(c *ui.Context, tabID string) {
	s.SettingsOpen.Set(false)
	if s.GovernanceOpen != nil {
		s.GovernanceOpen.Set(false)
	}
	targetTier, targetTracked := MemoryActive, false
	if tab, ok := s.TabByID(tabID); ok && tab.ProfileID != "" {
		targetTracked = s.MemoryScheduler().Tracked(tab.ProfileID)
		targetTier = s.MemoryScheduler().Tier(tab.ProfileID)
	}
	if prev := s.ActiveTabID.Peek(); prev != "" && prev != tabID {
		if old, ok := s.TabByID(prev); ok && old.Kind == TabTopic {
			// Switching away pauses sampling, clears the topic throughput
			// ring and moves the old tab's message window to its private
			// disk cache so background tabs do not retain payloads in RAM.
			s.pauseTopicViz(old.ID, old.ProfileID, old.Topic)
			s.suspendTopicTabMemory(prev)
		}
	}
	if tab, ok := s.TabByID(tabID); ok && tab.ProfileID != "" {
		if s.ActiveProfileID.Peek() != tab.ProfileID {
			if _, ok := s.connectedProfile(tab.ProfileID); ok {
				s.SetActiveProfile(c, tab.ProfileID)
			}
		}
	}
	s.ActiveTabID.Set(tabID)
	if tab, ok := s.TabByID(tabID); ok && tab.ProfileID != "" {
		if tab.Kind == TabTopic {
			s.touchTabUse(tabID)
		}
		s.TouchProfileMemory(tab.ProfileID)
		if tab.Kind == TabTopic {
			s.hydrateTopicTabMemory(tabID)
			if targetTracked && targetTier != MemoryActive {
				s.rehydrateTabMessages(c, tabID)
			}
		}
	}
}

// UpsertProfile saves a new or edited profile, persists it and updates state.
// Editing an existing profile is refused while it is connecting or connected;
// the caller should ask the user to disconnect first. It reports whether the
// profile was saved.
func (s *AppState) UpsertProfile(c *ui.Context, p kafka.ClusterProfile) bool {
	p.Normalize()
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	replaced := false
	for i := range profiles {
		if profiles[i].ID == p.ID {
			replaced = true
			break
		}
	}
	if replaced && s.ProfileBusy(p.ID) {
		s.Debugf("profile", tr("拒绝编辑连接 %s：当前处于连接状态"), p.Name)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先断开连接"), Description: tr("编辑连接配置前需要先断开当前连接"), Type: "error"})
		}
		return false
	}
	for i := range profiles {
		if profiles[i].ID == p.ID {
			profiles[i] = p
			break
		}
	}
	if !replaced {
		if len(profiles) >= MaxConnections {
			s.Debugf("profile", tr("拒绝新建连接：已达上限 %d 个"), MaxConnections)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("无法新建连接"), Description: fmt.Sprintf(tr("连接数已达上限 %d 个，请先清理不需要的连接"), MaxConnections), Type: "error"})
			}
			return false
		}
		profiles = append(profiles, p)
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	// Select the first saved connection automatically, but keep the current
	// active connection when adding another one so online sessions and their
	// open tabs are not disturbed.
	if s.ActiveProfileID.Peek() == "" {
		s.SetActiveProfile(c, p.ID)
	}
	s.Debugf("profile", tr("保存连接 %s（ID=%s，新建=%v）"), p.Name, p.ID, !replaced)
	return true
}

// DuplicateProfile copies a profile with a fresh ID and a "(副本)" name. The
// source profile must be disconnected so a live session is never duplicated
// mid-flight.
func (s *AppState) DuplicateProfile(c *ui.Context, id string) {
	if s.ProfileBusy(id) {
		s.Debugf("profile", tr("拒绝复制连接 %s：当前处于连接状态"), id)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先断开连接"), Description: tr("复制连接前需要先断开当前连接"), Type: "error"})
		}
		return
	}
	p, ok := s.Profile(id)
	if !ok {
		return
	}
	cp := p.Clone()
	cp.ID = kafka.NewID()
	// A duplicated connection is a separate client on the broker, so give it
	// its own random client.id instead of sharing the source profile's.
	cp.ClientID = kafka.NewClientID()
	cp.Name = p.Name + tr(" 副本")
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	if len(profiles) >= MaxConnections {
		s.Debugf("profile", tr("拒绝复制连接：已达上限 %d 个"), MaxConnections)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("无法复制连接"), Description: fmt.Sprintf(tr("连接数已达上限 %d 个，请先清理不需要的连接"), MaxConnections), Type: "error"})
		}
		return
	}
	profiles = append(profiles, cp)
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	s.Debugf("profile", tr("复制连接 %s → %s"), p.Name, cp.Name)
}

// DeleteProfile removes a profile, its isolated password, its runtime state
// and its tabs. The profile must be disconnected first. If it was the active
// connection the workspace is reset so no stale brokers, topics or tabs from
// the deleted cluster remain visible.
func (s *AppState) DeleteProfile(c *ui.Context, id string) {
	if s.ProfileBusy(id) {
		s.Debugf("profile", tr("拒绝删除连接 %s：当前处于连接状态"), id)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先断开连接"), Description: tr("删除连接前需要先断开当前连接"), Type: "error"})
		}
		return
	}
	s.stopTailsFor(id)
	if rt, ok := s.runtimes[id]; ok && rt.KSQL != nil {
		rt.KSQL.stop()
	}
	profiles := s.Profiles.Peek()
	out := make([]kafka.ClusterProfile, 0, len(profiles))
	for _, p := range profiles {
		if p.ID != id {
			out = append(out, p)
		}
	}
	wasActive := s.ActiveProfileID.Peek() == id
	s.Profiles.Set(out)
	// SaveProfiles rewrites credentials.json from the remaining profiles,
	// which removes the deleted profile's password as well.
	s.SaveProfiles(c)

	m := maps.Clone(s.ConnStates.Peek())
	delete(m, id)
	s.ConnStates.Set(m)
	s.dropRuntime(id)
	s.MemoryScheduler().Remove(id)
	s.removeProfileSnapshots(c, id)
	s.ForgetConnectivityReport(c, id)
	s.forgetPinnedColumnsForProfile(c, id)

	if wasActive {
		s.clearActiveView()
		s.ActiveProfileID.Set("")
	}
	// Close tabs of the removed profile (and of any stale profile when the
	// active connection is gone).
	var kept []WorkspaceTab
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID == id || (wasActive && !profileExists(out, t.ProfileID)) {
			s.DropTopicData(t.ID)
			continue
		}
		kept = append(kept, t)
	}
	s.Tabs.Set(kept)
	if wasActive && len(out) > 0 {
		next := out[0].ID
		for _, t := range kept {
			if _, ok := s.connectedProfile(t.ProfileID); ok {
				next = t.ProfileID
				break
			}
		}
		s.SetActiveProfile(c, next)
	}
	s.ensureActiveTab()
	if c != nil {
		c.AddToast(ui.Toast{Title: tr("已删除连接"), Description: tr("连接配置与隔离存储的密码已清理")})
	}
	s.Debugf("profile", tr("已删除连接（ID=%s）"), id)
}

func profileExists(profiles []kafka.ClusterProfile, id string) bool {
	for _, p := range profiles {
		if p.ID == id {
			return true
		}
	}
	return false
}

// ConnectProfile tests and connects the profile in the background, then loads
// brokers, topics and opens the cluster overview tab.
func (s *AppState) ConnectProfile(c *ui.Context, id string) {
	p, ok := s.Profile(id)
	if !ok {
		return
	}
	s.connectProfile(c, id, p, false)
}

// resetInFlightFor clears the per-tab and per-module in-flight flags of one
// profile after its task context has been reset. Callbacks of canceled tasks
// are discarded by RunProfileAsync, so without this the UI would stay stuck in
// a loading / saving / scanning state until the tab is closed. It also cancels
// the topic-tab live tails and streaming scans of the profile.
func (s *AppState) resetInFlightFor(id string) {
	if rt, ok := s.runtimes[id]; ok {
		rt.TopicsLoading.Set(false)
		rt.HealthLoading.Set(false)
		if rt.Groups != nil {
			rt.Groups.Loading.Set(false)
			rt.Groups.DetailLoading.Set(false)
			rt.Groups.Resetting.Set(false)
		}
		if rt.KSQL != nil {
			rt.KSQL.Loading.Set(false)
			rt.KSQL.DetailLoading.Set(false)
			rt.KSQL.Running.Set(false)
		}
		if rt.ACL != nil {
			rt.ACL.Loading.Set(false)
			rt.ACL.Submitting.Set(false)
		}
		if rt.LogDirs != nil {
			rt.LogDirs.gen++
			rt.LogDirs.Loading.Set(false)
		}
		if rt.TopicLifecycleLoading != nil {
			rt.TopicLifecycleLoading.Set(false)
		}
		if rt.TopicLifecycle != nil {
			rt.TopicLifecycle.Set(map[string]kafka.TopicLifecycle{})
		}
		if rt.TopicLifecycleErr != nil {
			rt.TopicLifecycleErr.Set("")
		}
		if rt.Reassign != nil {
			rt.Reassign.gen++
			rt.Reassign.stopPoll()
			rt.Reassign.Loading.Set(false)
			rt.Reassign.Executing.Set(false)
			rt.Reassign.Canceling.Set(false)
		}
	}
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID != id || t.Kind != TabTopic {
			continue
		}
		d, ok := s.topicData[t.ID]
		if !ok || d == nil {
			continue
		}
		if d.tailCancel != nil {
			d.tailCancel()
			d.tailCancel = nil
		}
		d.tailGen++
		if d.scanCancel != nil {
			d.scanCancel()
			d.scanCancel = nil
		}
		d.scanGen++
		d.Loading.Set(false)
		d.Sending.Set(false)
		d.ConfigLoading.Set(false)
		d.ConfigSaving.Set(false)
		d.ScanRunning.Set(false)
		d.SkewLoading.Set(false)
		d.TailRunning.Set(false)
	}
	if s.ActiveProfileID.Peek() == id {
		s.TopicsLoading.Set(false)
		s.HealthLoading.Set(false)
	}
}

// ReconnectCluster reloads the newest persisted profile first (including the
// isolated SASL password, explicit client.id and ExtraProperties) and then
// reconnects. When the profile is already the active connection, open tabs are
// preserved and their watermarks/configs are refreshed.
func (s *AppState) ReconnectCluster(c *ui.Context, id string) {
	p, ok := s.Profile(id)
	if !ok || s.ConnStateOf(id).Status == StatusConnecting {
		return
	}
	s.stopTailsFor(id)
	s.stopKSQLFor(id)
	// Cancel background work of the previous session before reconnecting;
	// other profiles keep running their own tasks. Canceled tasks discard
	// their callbacks, so clear their loading flags for the new session.
	s.resetProfileContext(id)
	s.resetInFlightFor(id)
	if s.Store != nil {
		data, err := s.Store.Load()
		if err != nil {
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("重新加载连接配置失败"), Description: err.Error(), Type: "error"})
			}
			return
		}
		for _, saved := range data.Profiles {
			if saved.ID != id {
				continue
			}
			saved.Normalize()
			saved.Folder = NormalizeFolderPathLenient(saved.Folder)
			p = saved
			profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
			for i := range profiles {
				if profiles[i].ID == id {
					profiles[i] = p
					break
				}
			}
			s.Profiles.Set(profiles)
			break
		}
	}
	preserve := s.ConnStateOf(id).Status == StatusConnected
	s.Debugf("conn", tr("重新连接 %s（保留标签=%v）"), p.Name, preserve)
	s.connectProfile(c, id, p, preserve)
}

// DisconnectCluster clears the runtime session of one profile while keeping
// its saved configuration. Tabs, brokers, topics and groups of that profile
// are discarded without being persisted; other connections stay online.
func (s *AppState) DisconnectCluster(c *ui.Context, id string) {
	s.disconnectProfile(c, id, true)
}

// disconnectProfile tears down one live or in-flight session. Every piece of
// runtime data (cached messages, brokers, topics, health, groups, ksqlDB, ACL
// and visualization rings) is dropped instead of saved, while the saved
// connection configuration stays untouched. When notify is true a toast is
// shown for a single-profile disconnect; folder batch disconnects aggregate
// one toast in DisconnectFolder.
func (s *AppState) disconnectProfile(c *ui.Context, id string, notify bool) bool {
	p, ok := s.Profile(id)
	if !ok {
		return false
	}
	status := s.ConnStateOf(id).Status
	if status == StatusIdle {
		return false
	}
	// A single disconnect while a folder batch job is still working on this
	// profile must stop that job as well; otherwise a queued or in-flight
	// attempt would reconnect the profile afterward or keep its slot pinned.
	s.cancelFolderJobsForProfile(id)
	if status == StatusConnecting {
		// Abort the in-flight attempt and discard its callback before it can
		// write brokers/topics or flip the state back to connected.
		s.resetProfileContext(id)
		s.resetInFlightFor(id)
	} else {
		s.stopTailsFor(id)
		s.stopKSQLFor(id)
	}
	s.setConnState(id, ConnState{Status: StatusIdle, Message: tr("已断开"), CheckedAt: time.Now()})
	wasActive := s.ActiveProfileID.Peek() == id
	closedTabs := 0
	s.resetRuntime(id)
	if wasActive {
		s.clearActiveView()
	}
	// Close every tab that belongs to the profile (cluster overview, topic and
	// consumer-group tabs) and drop their cached data.
	var kept []WorkspaceTab
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID == id {
			s.DropTopicData(t.ID)
			closedTabs++
			continue
		}
		kept = append(kept, t)
	}
	s.Tabs.Set(kept)
	// If tabs of another connected profile remain, focus that profile so the
	// workspace never shows cleared data under the disconnected profile.
	if wasActive && len(kept) > 0 {
		for _, t := range kept {
			if t.ProfileID != id {
				if _, ok := s.connectedProfile(t.ProfileID); ok {
					s.SetActiveProfile(c, t.ProfileID)
					break
				}
			}
		}
	}
	s.ensureActiveTab()
	s.Debugf("conn", tr("断开连接 %s，关闭 %d 个标签"), p.Name, closedTabs)
	if notify && c != nil {
		c.AddToast(ui.Toast{Title: tr("已断开 ") + p.Name, Description: tr("连接配置仍保留，可随时重新连接")})
	}
	return true
}

func (s *AppState) connectProfile(c *ui.Context, id string, p kafka.ClusterProfile, preserveTabs bool) {
	s.connectProfileWithDone(c, id, p, preserveTabs, nil)
}

// connectProfileWithDone runs the connection flow and invokes done on the UI
// thread once the attempt finishes (success or failure). The folder batch
// connector uses it to release its concurrency slot; done may be nil.
func (s *AppState) connectProfileWithDone(c *ui.Context, id string, p kafka.ClusterProfile, preserveTabs bool, done func()) {
	finish := func() {
		if done != nil {
			done()
		}
	}
	if s.ConnStateOf(id).Status == StatusConnecting {
		finish()
		return
	}
	s.setConnState(id, ConnState{Status: StatusConnecting, Message: tr("正在连接…")})
	s.Debugf("connect", tr("开始连接 %s（ID=%s，模式=%s，安全=%s，bootstrap=%s，zk_hosts=%s，zk_chroot=%s，client.id=%s，Kafka 版本=%s，扩展属性=%d）"),
		p.Name, p.ID, p.DiscoveryMode, p.SecurityProtocol, p.BootstrapServers, p.ZKHosts,
		kafka.ChrootDisplay(p.ZKChroot), p.ClientID, p.KafkaVersion, len(p.ExtraProperties))
	type result struct {
		test    *kafka.ConnectionTestResult
		brokers []kafka.BrokerInfo
		topics  []kafka.TopicSummary
		client  *kgo.Client
		target  *kafka.ResolvedTarget
	}
	s.RunProfileAsyncWithDrop(c, id, 45*time.Second, func(ctx context.Context) (result, error) {
		// One handshake now serves the test, broker list, topic list and the
		// warmed session client (instead of four separate clients).
		setup, err := kafka.EstablishSession(ctx, p)
		res := result{test: setup.Test}
		if setup != nil {
			res.brokers = setup.Brokers
			res.topics = setup.Topics
			res.client = setup.Client
			res.target = setup.Target
		}
		return res, err
	}, func(res result, err error) {
		if res.test != nil {
			for _, step := range res.test.Steps {
				s.Debugf("connect", "test step [%s] %s (%dms): %s", step.Status, step.Name, step.DurationMs, step.Detail)
			}
		}
		if err != nil {
			s.Debugf("connect", "connect failed raw error: %v", err)
			msg := kafka.FriendlyError(err)
			if res.test != nil && res.test.Error != "" {
				msg = res.test.Error
			}
			s.setConnState(id, ConnState{Status: StatusError, Message: msg, CheckedAt: time.Now()})
			s.Debugf("connect", tr("连接失败 %s：%s"), p.Name, msg)
			title := tr("连接失败：") + p.Name
			if preserveTabs {
				title = tr("重新连接失败：") + p.Name
			}
			c.AddToast(ui.Toast{Title: title, Description: msg, Type: "error"})
			finish()
			return
		}
		finish()
		rt := s.Runtime(id)
		rt.sessionTarget = res.target
		rt.clientPool.seedSession(res.client)
		rt.Brokers.Set(res.brokers)
		rt.BrokersError.Set("")
		if ctrl, ok := controllerFromBrokers(res.brokers); ok {
			s.noteController(rt, id, p.Name, ctrl)
		}
		rt.Topics.Set(res.topics)
		rt.TopicsLoading.Set(false)
		rt.TopicsError.Set("")
		rt.TopicsLoaded.Set(true)
		s.setConnState(id, ConnState{
			Status: StatusConnected, Message: tr("已连接"), CheckedAt: time.Now(),
			Brokers: res.test.Brokers, Topics: res.test.Topics,
		})
		s.Debugf("connect", tr("连接成功 %s：%d Broker / %d Topic"), p.Name, res.test.Brokers, res.test.Topics)
		if len(res.test.Bootstrap) > 0 {
			s.Debugf("connect", tr("解析后的种子地址：%s"), strings.Join(res.test.Bootstrap, ", "))
		}
		for _, b := range res.brokers {
			s.Debugf("connect", "broker id=%d host=%s port=%d controller=%v source=%s listener=%s",
				b.ID, b.Host, b.Port, b.IsController, b.Source, b.Listener)
		}
		s.SetActiveProfile(c, id)
		// Kick off health / disk / metrics collection for the new session.
		s.resetHealthFor(id)
		s.refreshHealthFor(c, id)
		// Topic lifecycle diagnostics are read-only and derived from the
		// freshly loaded topic list; load them without waiting for a manual
		// Topics refresh.
		s.RefreshTopicLifecycleFor(c, id)
		summary := fmt.Sprintf(tr("%d 个 Broker，%d 个 Topic"), res.test.Brokers, res.test.Topics)
		if preserveTabs {
			// Reconnect of the active profile: keep open tabs, refresh their
			// watermarks and invalidate cached topic configs.
			for _, t := range s.Tabs.Peek() {
				if t.Kind != TabTopic || t.ProfileID != id {
					continue
				}
				d, ok := s.topicData[t.ID]
				if !ok {
					continue
				}
				if ts, ok := findTopic(res.topics, t.Topic); ok {
					d.Partitions.Set(ts.Partitions)
					s.recordTopicVizRefresh(t.ID, id, t.Topic, topicPartitionsTotal(ts.Partitions))
				}
				d.ConfigLoaded.Set(false)
				d.Configs.Set(nil)
				d.ConfigInputs = map[string]*ui.Signal[string]{}
				d.ConfigRemoved.Set(map[string]bool{})
				d.ConfigResult.Set("")
			}
			s.LoadGroupsFor(c, id)
			c.AddToast(ui.Toast{Title: tr("已重新连接 ") + p.Name, Description: summary})
			return
		}
		// First connect or a second connection coming online: keep the tabs
		// of other connected profiles, open this profile's overview and
		// populate its sidebar tree with consumer groups.
		s.OpenBrokersTab(c)
		s.LoadGroupsFor(c, id) // populate the sidebar tree without opening a tab
		c.AddToast(ui.Toast{Title: tr("已连接 ") + p.Name, Description: summary})
	}, func(res result) {
		// The profile session ended while connecting: close the warmed client
		// instead of leaking its goroutines and sockets.
		if res.client != nil {
			res.client.Close()
		}
	})
}

// RefreshTopics reloads topics and watermarks for the active profile.
func (s *AppState) RefreshTopics(c *ui.Context) {
	id := s.ActiveProfileID.Peek()
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.RefreshTopicsFor(c, id)
}

// RefreshTopicsFor reloads topics and watermarks for one connected profile.
// The result always lands in that profile's runtime; it is mirrored into the
// workspace view signals only while the profile is active.
func (s *AppState) RefreshTopicsFor(c *ui.Context, id string) {
	p, ok := s.connectedProfile(id)
	if !ok {
		return
	}
	rt := s.Runtime(id)
	if rt.TopicsLoading.Peek() {
		return
	}
	rt.TopicsLoading.Set(true)
	rt.TopicsError.Set("")
	if s.ActiveProfileID.Peek() == id {
		s.TopicsLoading.Set(true)
		s.TopicsError.Set("")
	}
	s.RunProfileAsync(c, id, 40*time.Second, func(ctx context.Context) ([]kafka.TopicSummary, error) {
		if cl, release, ok := rt.clientPool.borrowShared(); ok {
			defer release()
			return kafka.ListTopicsWithClient(ctx, cl)
		}
		return kafka.ListTopics(ctx, p)
	}, func(topics []kafka.TopicSummary, err error) {
		rt.TopicsLoading.Set(false)
		if s.ActiveProfileID.Peek() == id {
			s.TopicsLoading.Set(false)
		}
		if err != nil {
			msg := kafka.FriendlyError(err)
			rt.TopicsError.Set(msg)
			if s.ActiveProfileID.Peek() == id {
				s.TopicsError.Set(msg)
			}
			s.Debugf("topics", tr("刷新 Topic 失败：%s"), msg)
			return
		}
		rt.Topics.Set(topics)
		rt.TopicsLoaded.Set(true)
		if s.ActiveProfileID.Peek() == id {
			s.Topics.Set(topics)
			s.TopicsProfile.Set(id)
		}
		s.Debugf("topics", tr("刷新 Topic 成功：%d 个 Topic"), len(topics))
		s.refreshHealthFor(c, id)
		s.RefreshTopicLifecycleFor(c, id)
		// Update partition watermarks of open topic tabs.
		for _, t := range s.Tabs.Peek() {
			if t.Kind != TabTopic || t.ProfileID != id {
				continue
			}
			if d, ok := s.topicData[t.ID]; ok {
				if ts, ok := findTopic(topics, t.Topic); ok {
					d.Partitions.Set(ts.Partitions)
					s.recordTopicVizRefresh(t.ID, id, t.Topic, topicPartitionsTotal(ts.Partitions))
				}
			}
		}
	})
}

// RefreshBrokers reloads broker metadata for the active profile.
func (s *AppState) RefreshBrokers(c *ui.Context) {
	id := s.ActiveProfileID.Peek()
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.RefreshBrokersFor(c, id)
}

// RefreshBrokersFor reloads broker metadata for one connected profile.
func (s *AppState) RefreshBrokersFor(c *ui.Context, id string) {
	p, ok := s.connectedProfile(id)
	if !ok {
		return
	}
	rt := s.Runtime(id)
	rt.BrokersError.Set("")
	if s.ActiveProfileID.Peek() == id {
		s.BrokersError.Set("")
	}
	target := rt.sessionTarget
	s.RunProfileAsync(c, id, 25*time.Second, func(ctx context.Context) ([]kafka.BrokerInfo, error) {
		if target != nil {
			if cl, release, ok := rt.clientPool.borrowShared(); ok {
				defer release()
				return kafka.BrokersWithClient(ctx, cl, p, target)
			}
		}
		return kafka.Brokers(ctx, p)
	}, func(brokers []kafka.BrokerInfo, err error) {
		if err != nil {
			msg := kafka.FriendlyError(err)
			rt.BrokersError.Set(msg)
			if s.ActiveProfileID.Peek() == id {
				s.BrokersError.Set(msg)
			}
			s.Debugf("brokers", tr("刷新 Broker 失败：%s"), msg)
			return
		}
		rt.Brokers.Set(brokers)
		if s.ActiveProfileID.Peek() == id {
			s.Brokers.Set(brokers)
		}
		if ctrl, ok := controllerFromBrokers(brokers); ok {
			s.noteController(rt, id, p.Name, ctrl)
		}
		s.Debugf("brokers", tr("刷新 Broker 成功：%d 个 Broker"), len(brokers))
		// Health has its own refresh button and RefreshTopics already triggers
		// it; skipping it here avoids a duplicate DescribeLogDirs + metrics
		// scrape when the workspace "刷新" button refreshes both lists.
	})
}

// resetHealthFor clears one profile's health snapshot and invalidates its
// in-flight refreshes.
func (s *AppState) resetHealthFor(id string) {
	rt := s.Runtime(id)
	s.healthMu.Lock()
	rt.healthGen++
	rt.metricsPrev = nil
	s.healthMu.Unlock()
	rt.Health.Set(nil)
	rt.HealthError.Set("")
	rt.HealthLoading.Set(false)
	// The shared Topic health filter is only meaningful with a health
	// snapshot; clear it together with the snapshot so views never show a
	// filter chip while rendering unfiltered Topics.
	if rt.TopicHealthFilter != nil {
		rt.TopicHealthFilter.Set("")
	}
	if s.ActiveProfileID.Peek() == id {
		s.Health.Set(nil)
		s.HealthError.Set("")
		s.HealthLoading.Set(false)
	}
}

// RefreshHealth collects cluster health, disk usage and optional host metrics
// for the active profile in the background. DescribeLogDirs and metrics
// failures degrade gracefully inside the snapshot instead of failing it.
func (s *AppState) RefreshHealth(c *ui.Context) {
	s.RefreshHealthFor(c, s.ActiveProfileID.Peek())
}

// RefreshHealthFor collects cluster health for one explicit connected profile.
// The result always lands in that profile's runtime, never in the active view
// of another cluster.
func (s *AppState) RefreshHealthFor(c *ui.Context, id string) {
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.refreshHealthFor(c, id)
}

func (s *AppState) refreshHealthFor(c *ui.Context, id string) {
	p, ok := s.connectedProfile(id)
	if !ok {
		return
	}
	rt := s.Runtime(id)
	if rt.HealthLoading.Peek() {
		return
	}
	rt.HealthLoading.Set(true)
	rt.HealthError.Set("")
	if s.ActiveProfileID.Peek() == id {
		s.HealthLoading.Set(true)
		s.HealthError.Set("")
	}
	metricsURL := ""
	if s.Prefs != nil {
		metricsURL = s.Prefs.Peek().EffectiveMetricsURL()
	}
	s.healthMu.Lock()
	gen := rt.healthGen
	prev := rt.metricsPrev
	s.healthMu.Unlock()
	type result struct {
		health *kafka.ClusterHealth
		prev   *kafka.MetricsPrev
	}
	target := rt.sessionTarget
	s.RunProfileAsync(c, id, 40*time.Second, func(ctx context.Context) (result, error) {
		var (
			h    *kafka.ClusterHealth
			next *kafka.MetricsPrev
			err  error
		)
		if target != nil {
			if cl, release, ok := rt.clientPool.borrowShared(); ok {
				defer release()
				h, next, err = kafka.CollectHealthWithClient(ctx, cl, p, target, metricsURL, prev)
			} else {
				h, next, err = kafka.CollectHealth(ctx, p, metricsURL, prev)
			}
		} else {
			h, next, err = kafka.CollectHealth(ctx, p, metricsURL, prev)
		}
		if err != nil {
			return result{}, err
		}
		return result{health: h, prev: next}, nil
	}, func(res result, err error) {
		s.healthMu.Lock()
		stale := gen != rt.healthGen
		if !stale && res.prev != nil {
			rt.metricsPrev = res.prev
		}
		s.healthMu.Unlock()
		if stale {
			return
		}
		rt.HealthLoading.Set(false)
		if s.ActiveProfileID.Peek() == id {
			s.HealthLoading.Set(false)
		}
		if err != nil {
			msg := kafka.FriendlyError(err)
			rt.HealthError.Set(msg)
			if s.ActiveProfileID.Peek() == id {
				s.HealthError.Set(msg)
			}
			s.Debugf("health", tr("采集集群健康失败：%s"), msg)
			s.Debugf("health", "raw health error: %v", err)
			return
		}
		rt.Health.Set(res.health)
		if s.ActiveProfileID.Peek() == id {
			s.Health.Set(res.health)
		}
		if res.health != nil {
			s.noteController(rt, id, p.Name, res.health.Controller)
		}
		if h := res.health; h != nil {
			s.Debugf("health", tr("采集集群健康成功：状态=%s 评分=%d Brokers=%d/%d Topics=%d 分区=%d 副本不足=%d 离线分区=%d 问题=%d 磁盘目录=%d 指标源=%v"),
				h.StatusLabel, h.Score, h.Brokers, h.ExpectedBrokers, h.Topics, h.Partitions,
				h.UnderReplicated, h.OfflinePartitions, len(h.Issues), len(h.Dirs), h.Metrics.Configured)
		}
	})
}

// TopicConfigValue is the value shown in the inline editor: the effective
// value if Kafka returned one, otherwise an empty string.
func TopicConfigValue(c kafka.TopicConfig) string {
	if c.HasValue {
		return c.Value
	}
	return ""
}

// TopicConfigFallback is the value that will apply after a custom override is
// removed. Kafka returns the default/static value as a synonym; kfake may
// return none, in which case the effective value is shown as a hint only.
func TopicConfigFallback(c kafka.TopicConfig) string {
	if len(c.Synonyms) == 0 {
		return ""
	}
	for _, syn := range c.Synonyms {
		if strings.TrimSpace(syn.Value) != "" {
			return syn.Value
		}
	}
	return ""
}

// LoadTopicConfigs fetches the topic's configuration and resets the local
// edit drafts. The tab's profile and topic are resolved from the tab id.
func (s *AppState) LoadTopicConfigs(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.ConfigLoading.Peek() {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.ConfigErr.Set(tr("当前连接已断开，请重新连接后再加载配置"))
		return
	}
	d.ConfigLoading.Set(true)
	d.ConfigErr.Set("")
	rt := s.Runtime(p.ID)
	s.RunProfileAsync(c, p.ID, 30*time.Second, func(ctx context.Context) ([]kafka.TopicConfig, error) {
		if cl, release, ok := rt.clientPool.borrowShared(); ok {
			defer release()
			configs, errs := kafka.DescribeTopicsConfigsWithClient(ctx, cl, []string{tab.Topic})
			if err := errs[tab.Topic]; err != nil {
				return nil, err
			}
			if list, ok := configs[tab.Topic]; ok {
				return list, nil
			}
		}
		return kafka.DescribeTopicConfigs(ctx, p, tab.Topic)
	}, func(list []kafka.TopicConfig, err error) {
		d.ConfigLoading.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			d.ConfigErr.Set(msg)
			s.Debugf("config", tr("加载 Topic 配置失败 %s：%s"), tab.Topic, msg)
			return
		}
		s.Debugf("config", tr("加载 Topic 配置成功 %s：%d 项"), tab.Topic, len(list))
		inputs := make(map[string]*ui.Signal[string], len(list))
		for _, cfg := range list {
			inputs[cfg.Name] = ui.NewSignal(TopicConfigValue(cfg))
		}
		d.Configs.Set(list)
		d.ConfigInputs = inputs
		d.ConfigRemoved.Set(map[string]bool{})
		d.ConfigEdit.Set("")
		d.ConfigErr.Set("")
		d.ConfigLoaded.Set(true)
	})
}

// BuildConfigChanges compares the inline drafts against the last loaded
// configuration and returns the minimal set of changes to apply.
func BuildConfigChanges(d *TopicData) []kafka.TopicConfigChange {
	removed := d.ConfigRemoved.Peek()
	out := make([]kafka.TopicConfigChange, 0)
	for _, cfg := range d.Configs.Peek() {
		input, ok := d.ConfigInputs[cfg.Name]
		if !ok {
			continue
		}
		oldValue := ""
		if cfg.HasValue {
			oldValue = cfg.Value
		}
		if removed[cfg.Name] {
			if !cfg.IsCustom {
				continue
			}
			out = append(out, kafka.TopicConfigChange{
				Name: cfg.Name, OldValue: oldValue, OldSource: cfg.SourceLabel,
				NewValue: TopicConfigFallback(cfg), Remove: true,
			})
			continue
		}
		newValue := input.Peek()
		if newValue == oldValue {
			continue
		}
		out = append(out, kafka.TopicConfigChange{
			Name: cfg.Name, OldValue: oldValue, OldSource: cfg.SourceLabel,
			NewValue: newValue,
		})
	}
	return out
}

// SaveTopicConfigs applies a staged batch and reloads the configuration so
// the UI reflects the broker's authoritative values.
func (s *AppState) SaveTopicConfigs(c *ui.Context, tabID string, changes []kafka.TopicConfigChange) {
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.ConfigSaving.Peek() {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.ConfigResult.Set(tr("保存失败：当前连接已断开，请重新连接"))
		return
	}
	if s.writeBlocked(c, p, kafka.WriteAlterTopicConfig) {
		d.ConfigResult.Set(tr("只读模式已开启，禁止修改 Topic 配置"))
		return
	}
	if err := kafka.ValidateConfigChanges(changes); err != nil {
		d.ConfigResult.Set(tr("保存失败：") + err.Error())
		return
	}
	endWork := s.BeginMemoryWork(p.ID, "alter-config")
	d.ConfigSaving.Set(true)
	d.ConfigResult.Set("")
	s.RunProfileAsync(c, p.ID, 30*time.Second, func(ctx context.Context) (bool, error) {
		return true, kafka.AlterTopicConfigs(ctx, p, tab.Topic, changes)
	}, func(_ bool, err error) {
		endWork()
		d.ConfigSaving.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("config", tr("保存 Topic 配置失败 %s：%s"), tab.Topic, msg)
			s.auditWrite(p, string(kafka.WriteAlterTopicConfig), "topic", tab.Topic, AuditResultFailed,
				fmt.Sprintf("changes=%d", len(changes)), err)
			d.ConfigResult.Set(tr("保存失败：") + msg)
			c.AddToast(ui.Toast{Title: tr("保存 Topic 配置失败"), Description: msg, Type: "error"})
			return
		}
		s.auditWrite(p, string(kafka.WriteAlterTopicConfig), "topic", tab.Topic, AuditResultOK,
			fmt.Sprintf("changes=%d", len(changes)), nil)
		s.Debugf("config", tr("保存 Topic 配置成功 %s：%d 项变更"), tab.Topic, len(changes))
		d.ConfigResult.Set(fmt.Sprintf(tr("已保存 %d 项配置变更"), len(changes)))
		c.AddToast(ui.Toast{Title: tr("Topic 配置已更新"), Description: fmt.Sprintf(tr("%s：%d 项变更"), tab.Topic, len(changes))})
		s.LoadTopicConfigs(c, tabID)
	})
}

func findTopic(topics []kafka.TopicSummary, name string) (kafka.TopicSummary, bool) {
	for _, t := range topics {
		if t.Name == name {
			return t, true
		}
	}
	return kafka.TopicSummary{}, false
}

// ensureSingletonTab opens or focuses the single tab of one kind for one
// cluster. Deduplication is keyed by (profile/cluster ID, tab kind) rather
// than the title or a transient ID, so the same cluster overview / groups /
// ksqlDB / ACL tab can never be opened twice. It returns the focused tab ID
// and whether a new tab was created.
func (s *AppState) ensureSingletonTab(kind, profileID, id, title string) (string, bool) {
	tabs := s.Tabs.Peek()
	existingID := ""
	kept := make([]WorkspaceTab, 0, len(tabs)+1)
	for _, t := range tabs {
		if t.Kind == kind && t.ProfileID == profileID {
			if existingID == "" {
				existingID = t.ID
				kept = append(kept, t)
			}
			continue
		}
		kept = append(kept, t)
	}
	if existingID != "" {
		if len(kept) != len(tabs) {
			s.Tabs.Set(kept)
		}
		s.setActiveTabCell(existingID)
		return existingID, false
	}
	tab := WorkspaceTab{ID: id, Kind: kind, Title: title, ProfileID: profileID}
	s.Tabs.Set(append(kept, tab))
	s.setActiveTabCell(id)
	return id, true
}

// OpenBrokersTab opens (or focuses) the cluster overview tab of the active
// profile.
func (s *AppState) OpenBrokersTab(c *ui.Context) {
	s.OpenBrokersTabFor(c, s.ActiveProfileID.Peek())
}

// OpenBrokersTabFor opens (or focuses) the cluster overview tab of one
// explicit connected profile, switching the active connection to it so the
// workspace always renders that cluster.
func (s *AppState) OpenBrokersTabFor(c *ui.Context, profileID string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Description: tr("当前连接已断开，请先重新连接")})
		}
		return
	}
	s.ActivateProfile(c, p.ID)
	s.SettingsOpen.Set(false)
	if s.GovernanceOpen != nil {
		s.GovernanceOpen.Set(false)
	}
	s.ensureSingletonTab(TabBrokers, p.ID, "brokers:"+p.ID, tr("集群概览"))
}

// OpenTopicTab opens (or focuses) a Topic detail tab of the active profile.
func (s *AppState) OpenTopicTab(c *ui.Context, topic string) {
	s.OpenTopicTabFor(c, s.ActiveProfileID.Peek(), topic)
}

// OpenTopicTabFor opens (or focuses) a Topic detail tab of one explicit
// connected profile. Each connection may keep up to
// Preferences.EffectiveMaxTopicTabs() Topic tabs open; opening another evicts
// that connection's least recently used Topic tabs. The tab always belongs to
// profileID even when another connection is active.
func (s *AppState) OpenTopicTabFor(c *ui.Context, profileID, topic string) {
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
	id := "topic:" + p.ID + ":" + topic
	for _, t := range s.Tabs.Peek() {
		if t.ID == id {
			s.setActiveTabCell(id)
			s.touchTabUse(id)
			return
		}
	}
	tabs := s.Tabs.Peek()
	limit := s.Prefs.Peek().EffectiveMaxTopicTabs()
	type candidate struct {
		tab   WorkspaceTab
		at    int64
		order int
	}
	var candidates []candidate
	for i, t := range tabs {
		if t.Kind == TabTopic && t.ProfileID == p.ID {
			candidates = append(candidates, candidate{tab: t, at: s.tabUseAt[t.ID], order: i})
		}
	}
	need := len(candidates) - limit + 1
	evicted := map[string]bool{}
	var evictedTopics []string
	if need > 0 {
		slices.SortStableFunc(candidates, func(a, b candidate) int {
			switch {
			case a.at < b.at:
				return -1
			case a.at > b.at:
				return 1
			case a.order < b.order:
				return -1
			case a.order > b.order:
				return 1
			default:
				return 0
			}
		})
		if need > len(candidates) {
			need = len(candidates)
		}
		for _, cand := range candidates[:need] {
			evicted[cand.tab.ID] = true
			evictedTopics = append(evictedTopics, cand.tab.Topic)
		}
	}
	kept := make([]WorkspaceTab, 0, len(tabs)+1-need)
	for _, t := range tabs {
		if evicted[t.ID] {
			s.DropTopicData(t.ID)
			continue
		}
		kept = append(kept, t)
	}
	tab := WorkspaceTab{ID: id, Kind: TabTopic, Title: "Topic · " + topic, Topic: topic, ProfileID: p.ID}
	s.Tabs.Set(append(kept, tab))
	s.setActiveTabCell(id)
	s.touchTabUse(id)
	if len(evictedTopics) > 0 && c != nil {
		c.AddToast(ui.Toast{
			Title:       tr("已达 Topic 标签上限"),
			Description: fmt.Sprintf(tr("每个连接最多保留 %d 个 Topic 标签，已关闭最久未使用的标签：%s"), limit, strings.Join(evictedTopics, "、")),
		})
	}
	d := s.TopicDataFor(id, topic)
	topics := s.Topics.Peek()
	if s.TopicsProfile.Peek() != p.ID {
		topics = s.Runtime(p.ID).Topics.Peek()
	}
	if ts, ok := findTopic(topics, topic); ok {
		d.Partitions.Set(ts.Partitions)
		s.recordTopicVizRefresh(id, p.ID, topic, topicPartitionsTotal(ts.Partitions))
	}
	prefs := s.Prefs.Peek()
	prefs.LastTopic[p.ID] = topic
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
	if !d.Fetched.Peek() && !d.Loading.Peek() {
		s.FetchMessages(c, id)
	}
}

// OpenGroupsTab opens (or focuses) the single consumer-group detail tab of
// the active profile.
func (s *AppState) OpenGroupsTab(c *ui.Context, group ...string) {
	s.OpenGroupsTabFor(c, s.ActiveProfileID.Peek(), group...)
}

// OpenGroupsTabFor opens (or focuses) the single consumer-group detail tab of
// one explicit connected profile. A group ID may be supplied to select and
// load its detail directly from the sidebar tree or the all-groups list. The
// tab always belongs to profileID even when another connection is active.
func (s *AppState) OpenGroupsTabFor(c *ui.Context, profileID string, group ...string) {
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
	id := "groups:" + p.ID
	wanted := ""
	if len(group) > 0 {
		wanted = strings.TrimSpace(group[0])
	}
	gd := s.Runtime(p.ID).Groups
	if _, created := s.ensureSingletonTab(TabGroups, p.ID, id, tr("消费组详情")); !created {
		if wanted != "" {
			s.LoadGroupDetailFor(c, p.ID, wanted)
		} else if !gd.Loaded.Peek() && !gd.Loading.Peek() {
			s.LoadGroupsFor(c, p.ID)
		} else if sel := gd.SelectedGroup.Peek(); sel != "" && gd.Detail.Peek() == nil && !gd.DetailLoading.Peek() {
			s.LoadGroupDetailFor(c, p.ID, sel)
		}
		return
	}
	if wanted != "" {
		s.LoadGroupDetailFor(c, p.ID, wanted)
	}
	if !gd.Loaded.Peek() && !gd.Loading.Peek() {
		s.LoadGroupsFor(c, p.ID)
	}
	if wanted == "" {
		if sel := gd.SelectedGroup.Peek(); sel != "" && gd.Detail.Peek() == nil && !gd.DetailLoading.Peek() {
			s.LoadGroupDetailFor(c, p.ID, sel)
		}
	}
}

// OpenTopicsListFor opens (or focuses) the all-Topics list tab of one explicit
// connected profile. The list is read-only and bound to profileID; selecting
// a row opens a Topic detail tab for the same connection.
func (s *AppState) OpenTopicsListFor(c *ui.Context, profileID string) {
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
	s.ensureSingletonTab(TabTopicsList, p.ID, "topics-list:"+p.ID, tr("Topics 列表"))
	rt := s.Runtime(p.ID)
	if !rt.TopicsLoaded.Peek() && !rt.TopicsLoading.Peek() {
		s.RefreshTopicsFor(c, p.ID)
	}
}

// OpenGroupsListFor opens (or focuses) the all-consumer-groups list tab of one
// explicit connected profile. Selecting a row opens the consumer-group detail
// tab for the same connection.
func (s *AppState) OpenGroupsListFor(c *ui.Context, profileID string) {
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
	s.ensureSingletonTab(TabGroupsList, p.ID, "groups-list:"+p.ID, tr("消费组列表"))
	gd := s.Runtime(p.ID).Groups
	if !gd.Loaded.Peek() && !gd.Loading.Peek() {
		s.LoadGroupsFor(c, p.ID)
	}
}

// CloseTab closes a tab and chooses a neighbour if it was active.
func (s *AppState) CloseTab(tabID string) {
	tabs := s.Tabs.Peek()
	idx := -1
	for i, t := range tabs {
		if t.ID == tabID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	closing := tabs[idx]
	s.DropTopicData(tabID)
	s.dropTabKindData(closing)
	next := append(append([]WorkspaceTab(nil), tabs[:idx]...), tabs[idx+1:]...)
	s.Tabs.Set(next)
	if s.ActiveTabID.Peek() == tabID {
		nextID := ""
		if len(next) > 0 {
			if idx < len(next) {
				nextID = next[idx].ID
			} else {
				nextID = next[len(next)-1].ID
			}
		}
		if nextID != "" {
			if t, ok := s.TabByID(nextID); ok && t.ProfileID != "" && t.ProfileID != s.ActiveProfileID.Peek() {
				if _, ok := s.connectedProfile(t.ProfileID); ok {
					s.SetActiveProfile(nil, t.ProfileID)
				}
			}
		}
		s.setActiveTabCell(nextID)
	}
}

func (s *AppState) ensureActiveTab() {
	tabs := s.Tabs.Peek()
	active := s.ActiveTabID.Peek()
	for _, t := range tabs {
		if t.ID == active {
			return
		}
	}
	if len(tabs) == 0 {
		s.setActiveTabCell("")
	} else {
		s.setActiveTabCell(tabs[0].ID)
	}
}

// dropTabKindData releases the cached state owned by a closed tab of a
// non-topic kind (reassignment workspace, LogDirs drill-down).
func (s *AppState) dropTabKindData(tab WorkspaceTab) {
	rt, ok := s.runtimes[tab.ProfileID]
	if !ok || rt == nil {
		return
	}
	switch tab.Kind {
	case TabReassign:
		resetReassignData(rt.Reassign)
	case TabLogDirs:
		resetLogDirsData(rt.LogDirs)
	}
}

// TabByID finds a tab.
func (s *AppState) TabByID(id string) (WorkspaceTab, bool) {
	for _, t := range s.Tabs.Peek() {
		if t.ID == id {
			return t, true
		}
	}
	return WorkspaceTab{}, false
}

// FetchMessages launches a read-only message fetch / scan for a topic tab
// using the tab's form signals. The single bounded scan path examines at most
// MaxFetchLimit (100000) records, matches the current filter while scanning
// and retains matched records within the 48 MiB payload budget. Progress,
// cancellation and the summary are exposed through ScanRunning / ScanProgress
// / ScanSummary.
func (s *AppState) FetchMessages(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.Loading.Peek() || d.ScanRunning.Peek() {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.Err.Set(tr("当前连接已断开，请重新连接后再拉取消息"))
		return
	}
	req, err := BuildFetchRequest(tab.Topic, d)
	if err != nil {
		d.Err.Set(err.Error())
		return
	}
	rt := s.Runtime(p.ID)
	parent := rt.ctx
	if parent == nil {
		parent = context.Background()
	}
	d.scanGen++
	gen := d.scanGen
	scanCtx, cancel := context.WithCancel(parent)
	d.scanCancel = cancel
	d.Loading.Set(true)
	d.ScanRunning.Set(true)
	d.Err.Set("")
	d.ScanProgress.Set(kafka.ScanProgress{})
	d.ScanSummary.Set(nil)
	s.Debugf("fetch", tr("拉取消息 %s（分区=%d 起始=%s 条数=%d 过滤=%q）"),
		req.Topic, req.Partition, req.Start, req.Limit, strings.TrimSpace(d.MessageFilter.Peek()))

	// Coalesce progress posts: at most one progress callback is queued on the
	// UI thread at a time and it always carries the newest snapshot, so a
	// fast scan cannot flood the event loop with per-poll signal updates.
	var progressMu sync.Mutex
	progressPending := false
	var latestProgress kafka.ScanProgress
	req.OnProgress = func(pr kafka.ScanProgress) {
		progressMu.Lock()
		latestProgress = pr
		if progressPending {
			progressMu.Unlock()
			return
		}
		progressPending = true
		progressMu.Unlock()
		c.Post(func() {
			progressMu.Lock()
			pr := latestProgress
			progressPending = false
			progressMu.Unlock()
			if gen != d.scanGen || parent.Err() != nil {
				return
			}
			d.ScanProgress.Set(pr)
		})
	}

	started := time.Now()
	endWork := BeginHeavyWork()
	go func() {
		defer endWork()
		runCtx, runCancel := context.WithTimeout(scanCtx, 120*time.Second)
		defer runCancel()
		// Reuse the connected session client when available; fall back to a
		// temporary client (closed by FetchMessagesDetailed) otherwise.
		var (
			msgs []kafka.MessageRecord
			sum  kafka.ScanSummary
			err  error
		)
		if cl, gen := rt.clientPool.take(); cl != nil {
			msgs, sum, err = kafka.FetchMessagesDetailedWithClient(runCtx, cl, p, req)
			rt.clientPool.put(cl, gen)
		} else {
			msgs, sum, err = kafka.FetchMessagesDetailed(runCtx, p, req)
		}
		// Drop the result immediately when the session ended or a newer fetch
		// superseded this one, instead of queueing a closure that keeps the
		// payload alive on the UI thread.
		if parent.Err() != nil || gen != d.scanGen {
			return
		}
		// Compute the retained payload estimate off the UI thread; the
		// scheduler tick then reads the cached value in O(1).
		msgsBytes := messagesRetainedBytes(msgs)
		c.Post(func() {
			if parent.Err() != nil {
				return
			}
			if gen != d.scanGen {
				return
			}
			cancel()
			d.scanCancel = nil
			d.Loading.Set(false)
			d.ScanRunning.Set(false)
			d.ScanProgress.Set(kafka.ScanProgress{
				Scanned: sum.Scanned, Matched: sum.Matched, ScannedBytes: sum.ScannedBytes,
				Kept: sum.Kept, KeptBytes: sum.KeptBytes, Partitions: sum.Partitions,
				ElapsedMs: sum.ElapsedMs, Done: true,
			})
			if err != nil && !sum.Canceled {
				msg := kafka.FriendlyError(err)
				d.Err.Set(msg)
				s.Debugf("fetch", tr("拉取消息失败 %s：%s"), tab.Topic, msg)
				s.Debugf("fetch", "raw fetch error topic=%s: %v", tab.Topic, err)
				return
			}
			summary := sum
			d.ScanSummary.Set(&summary)
			d.Err.Set("")
			d.Fetched.Set(true)
			// Record one bounded throughput sample for the visualization curve.
			elapsed := time.Since(started).Seconds()
			if elapsed <= 0 {
				elapsed = 0.001
			}
			s.appendTopicVizSample(tab.ID, p.ID, tab.Topic, kafka.SamplePoint{
				AtMs:       time.Now().UnixMilli(),
				MsgPerSec:  float64(sum.Scanned) / elapsed,
				BytePerSec: float64(sum.ScannedBytes) / elapsed,
			})
			d.TailReceived.Set(0)
			s.closeTopicDiskCache(d)
			if d.SelectedMessages != nil {
				d.SelectedMessages.Clear()
			}
			setTopicMessagesKnown(d, msgs, msgsBytes)
			if sum.Canceled {
				s.Debugf("fetch", tr("拉取已取消 %s：已扫描 %d 条，保留 %d 条"), tab.Topic, sum.Scanned, sum.Kept)
			} else {
				s.Debugf("fetch", tr("拉取消息成功 %s：扫描 %d 条，匹配 %d 条，保留 %d 条，耗时 %dms"),
					tab.Topic, sum.Scanned, sum.Matched, sum.Kept, sum.ElapsedMs)
			}
			// Only large fetches release enough temporary buffers to justify a
			// delayed FreeOSMemory pass; small fetches skip it.
			MaybeScheduleMemoryTrim(sum.ScannedBytes)
			if len(msgs) == 0 {
				d.SelectedKey.Set("")
				return
			}
			// Keep the selection if it still exists, otherwise choose the first.
			cur := d.SelectedKey.Peek()
			found := false
			for _, m := range msgs {
				if MessageKey(m) == cur {
					found = true
					break
				}
			}
			if !found {
				d.SelectedKey.Set(MessageKey(msgs[0]))
			}
		})
	}()
}

// tailFlushInterval bounds how often coalesced live records are flushed to the
// UI thread, so a busy topic cannot flood the event loop with one post per
// fetch batch. Live records also keep only the newest records within the
// left "条数" (FetchLimit) window instead of growing without bound.
const tailFlushInterval = 80 * time.Millisecond

// MaxTailRetainedBytes caps the raw payload bytes retained by one live tail
// window regardless of the "条数" count limit, mirroring the preview byte
// budget so large message bodies cannot grow the live view to hundreds of MiB.
const MaxTailRetainedBytes = 48 << 20

// tailEvent carries one poll result from the fetch goroutine to the tail loop.
type tailEvent struct {
	batch []kafka.MessageRecord
	err   error
}

// tailLimitFrom reads the left "条数" input as the live window size.
func tailLimitFrom(d *TopicData) (int, error) {
	raw := strings.TrimSpace(d.FetchLimit.Peek())
	if raw == "" {
		return storage.DefaultFetchLimit, nil
	}
	n, err := parseInt64Field(raw, tr("拉取条数"))
	if err != nil {
		return 0, err
	}
	if n < 1 || n > MaxFetchLimit {
		return 0, fmt.Errorf(tr("拉取条数需在 1–%d 之间"), MaxFetchLimit)
	}
	return int(n), nil
}

// trimTailWindow keeps only the newest limit records in a fresh slice so the
// previous backing array (and the dropped payloads) can be collected.
func trimTailWindow(msgs []kafka.MessageRecord, limit int) []kafka.MessageRecord {
	return trimTailWindowBytes(msgs, limit, 0)
}

// trimTailWindowBytes keeps the newest records that fit both the count limit
// and the retained-byte budget in a fresh slice. At least the newest record is
// kept even when it alone exceeds maxBytes.
func trimTailWindowBytes(msgs []kafka.MessageRecord, limit, maxBytes int) []kafka.MessageRecord {
	n := len(msgs)
	if n == 0 || limit <= 0 {
		return msgs
	}
	start := n
	bytes := 0
	for i := n - 1; i >= 0; i-- {
		if n-i > limit {
			break
		}
		size := kafka.MessageRetainedBytes(msgs[i])
		if maxBytes > 0 && bytes+size > maxBytes && start < n {
			break
		}
		bytes += size
		start = i
	}
	if start == 0 {
		return msgs
	}
	if start >= n {
		return nil
	}
	out := make([]kafka.MessageRecord, n-start)
	copy(out, msgs[start:])
	return out
}

// containsMessageKey reports whether key still exists in msgs.
func containsMessageKey(msgs []kafka.MessageRecord, key string) bool {
	for i := range msgs {
		if MessageKey(msgs[i]) == key {
			return true
		}
	}
	return false
}

// StartTail begins a live follow on the topic tab. It starts at the current
// end offset of each selected partition and streams newly arriving records
// into d.Messages, keeping only the newest records within the left "条数"
// limit. Fetch results from the background poller are coalesced and flushed
// to the UI thread at most every tailFlushInterval, so high-throughput topics
// cannot flood the event loop or grow the message list without bound. The full
// logical window is written to the tab's private disk cache; RAM keeps only
// the newest hot slice (MaxTailMemoryBytes), and closing the tab deletes the
// cache file. No consumer group is joined and no offset is committed.
func (s *AppState) StartTail(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.TailRunning.Peek() {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.TailErr.Set(tr("当前连接已断开，请重新连接后再实时消费"))
		return
	}
	req := kafka.TailRequest{Topic: tab.Topic, Partition: -1, Start: kafka.TailEnd}
	if ps := strings.TrimSpace(d.FetchPartition.Peek()); ps != "" {
		part, err := ParsePartition(ps)
		if err != nil {
			d.TailErr.Set(err.Error())
			return
		}
		req.Partition = part
	}
	limit, err := tailLimitFrom(d)
	if err != nil {
		d.TailErr.Set(err.Error())
		return
	}

	// The tail context derives from this profile's task context so that a
	// disconnect/reconnect/delete cancels the poll loop even if the tab-level
	// StopTail path is missed; other profiles' tails are independent.
	parent := s.Runtime(p.ID).ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)
	d.tailCancel = cancel
	d.tailGen++
	gen := d.tailGen
	d.TailRunning.Set(true)
	d.TailErr.Set("")
	d.Fetched.Set(true)
	d.TailReceived.Set(0)
	s.MemoryScheduler().Pin(p.ID, MemoryPinTailPrefix+tabID)

	// Start each live session from a clean, bounded live view instead of
	// mixing a previous snapshot with the live stream. The disk cache holds
	// the complete logical window; the in-memory window only keeps the newest
	// hot slice. If the cache cannot be created, fall back to the bounded
	// in-memory window rather than dropping data.
	cache := s.prepareTopicTailCache(tab, d, limit, int64(MaxTailRetainedBytes))
	hotMaxBytes := MaxTailRetainedBytes
	if cache != nil {
		hotMaxBytes = MaxTailMemoryBytes
	}
	setTopicMessagesKnown(d, []kafka.MessageRecord{}, 0)
	d.SelectedKey.Set("")
	if d.SelectedMessages != nil {
		d.SelectedMessages.Clear()
	}
	s.Debugf("tail", tr("开始实时消费 %s（分区=%d，保留最近 %d 条）"), tab.Topic, req.Partition, limit)

	// The window is mutated only inside posted UI callbacks below; it keeps
	// the newest records that fit both the count limit and the hot byte budget
	// without copying the whole slice on every flush.
	win := newMessageWindow(limit, hotMaxBytes)
	d.tailWin = win

	go func() {
		defer cancel()
		stream, err := kafka.StartTailStream(ctx, p, req)
		if err != nil {
			msg := kafka.FriendlyError(err)
			c.Post(func() {
				if gen != d.tailGen {
					return
				}
				s.Debugf("tail", tr("实时消费失败 %s：%s"), tab.Topic, msg)
				d.TailErr.Set(msg)
				d.TailRunning.Set(false)
				s.MemoryScheduler().Unpin(p.ID, MemoryPinTailPrefix+tabID)
			})
			return
		}
		defer stream.Close()

		// The poller runs separately so the tail loop can coalesce records on
		// a fixed cadence while Poll blocks waiting for new data.
		events := make(chan tailEvent, 4)
		go func() {
			defer close(events)
			for {
				batch, perr := stream.Poll(ctx)
				if ctx.Err() != nil {
					return
				}
				if perr != nil {
					select {
					case events <- tailEvent{err: perr}:
					case <-ctx.Done():
					}
					return
				}
				if len(batch) == 0 {
					continue
				}
				select {
				case events <- tailEvent{batch: batch}:
				case <-ctx.Done():
					return
				}
			}
		}()

		ticker := time.NewTicker(tailFlushInterval)
		defer ticker.Stop()
		// Preallocating the full "条数" window (up to 100000 records) would
		// reserve tens of MiB even for a quiet topic; grow from a small slice
		// instead and bound both count and bytes. The pending window coalesces
		// records between flushes without copying the whole buffer per poll.
		pending := newMessageWindow(limit, MaxTailRetainedBytes)
		received := 0
		totalBytes := int64(0)
		lastSampleAt := time.Now().UnixMilli()
		lastSampleMsgs := 0
		lastSampleBytes := int64(0)
		flush := func() {
			snap := pending.snapshot()
			if len(snap) == 0 {
				return
			}
			// Hand a copy of the pending batch to the UI thread; resetting the
			// pending window releases its references so payloads are not kept
			// alive twice while the UI callback is queued.
			batch := append([]kafka.MessageRecord(nil), snap...)
			pending.reset()
			total := received
			nowMs := time.Now().UnixMilli()
			dt := float64(nowMs-lastSampleAt) / 1000.0
			deltaMsgs := total - lastSampleMsgs
			deltaBytes := totalBytes - lastSampleBytes
			var msgPerSec, bytePerSec float64
			if dt > 0 {
				if deltaMsgs > 0 {
					msgPerSec = float64(deltaMsgs) / dt
				}
				if deltaBytes > 0 {
					bytePerSec = float64(deltaBytes) / dt
				}
			}
			lastSampleAt, lastSampleMsgs, lastSampleBytes = nowMs, total, totalBytes
			sample := kafka.SamplePoint{AtMs: nowMs, MsgPerSec: msgPerSec, BytePerSec: bytePerSec}

			var seqStart, seqEnd int64
			cacheErr := false
			if cache != nil {
				var aerr error
				seqStart, seqEnd, aerr = cache.Append(batch)
				if aerr != nil {
					cacheErr = true
					seqStart, seqEnd = 0, 0
					if s.Debug != nil {
						s.Debug.LogfQuiet("memory", "写入消息磁盘缓存失败（%s）：%v", tabID, aerr)
					}
				}
			}
			c.Post(func() {
				if gen != d.tailGen {
					return
				}
				active := s.ActiveTabID.Peek() == tab.ID
				if cacheErr {
					// Keep the full memory-bounded window if the disk write
					// failed; never silently drop records because of an I/O
					// error.
					if win.maxBytes < MaxTailRetainedBytes {
						win.maxBytes = MaxTailRetainedBytes
						d.cacheFull = false
					}
				}
				applyBatch := true
				skip := int64(0)
				if seqEnd > seqStart {
					if d.tailCacheApplied >= seqEnd {
						applyBatch = false
					} else if d.tailCacheApplied > seqStart {
						skip = d.tailCacheApplied - seqStart
					}
					d.tailCacheApplied = seqEnd
				}
				if applyBatch {
					add := batch
					if skip > 0 {
						if skip >= int64(len(batch)) {
							add = nil
						} else {
							add = batch[skip:]
						}
					}
					if active || cacheErr {
						if len(add) > 0 {
							win.add(add)
							msgs := win.snapshot()
							setTopicMessagesKnown(d, msgs, int64(win.bytes))
						}
					} else {
						// Background tail tabs keep only the disk cache; clear
						// their hot window until the user switches back.
						win.reset()
						setTopicMessagesKnown(d, nil, 0)
					}
				}
				d.TailReceived.Set(total)
				s.appendTopicVizSample(tab.ID, p.ID, tab.Topic, sample)
				if active {
					if msgs := d.Messages.Peek(); len(msgs) > 0 {
						key := d.SelectedKey.Peek()
						if key == "" || !containsMessageKey(msgs, key) {
							d.SelectedKey.Set(MessageKey(msgs[len(msgs)-1]))
						}
					}
				}
			})
		}
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-events:
				if !ok {
					return
				}
				if ev.err != nil {
					flush()
					msg := kafka.FriendlyError(ev.err)
					c.Post(func() {
						if gen != d.tailGen {
							return
						}
						s.Debugf("tail", tr("实时消费中断 %s：%s"), tab.Topic, msg)
						d.TailErr.Set(msg)
						d.TailRunning.Set(false)
						s.MemoryScheduler().Unpin(p.ID, MemoryPinTailPrefix+tabID)
					})
					return
				}
				pending.add(ev.batch)
				received += len(ev.batch)
				for _, m := range ev.batch {
					totalBytes += int64(len(m.Key) + len(m.Value))
				}
				// Flush early under high throughput so the temporary pending
				// window never grows far beyond the hot memory budget before
				// its records move to disk.
				if pending.bytes >= MaxTailMemoryBytes {
					flush()
				}
			case <-ticker.C:
				flush()
			}
		}
	}()
}

// StopTail ends the live follow of a topic tab. It is safe to call when no
// tail is running; pending posts from the previous generation are discarded.
func (s *AppState) StopTail(tabID string) {
	d, ok := s.topicData[tabID]
	if !ok {
		return
	}
	d.tailGen++
	if d.tailCancel != nil {
		d.tailCancel()
		d.tailCancel = nil
	}
	d.TailRunning.Set(false)
	if tab, ok := s.TabByID(tabID); ok && tab.Kind == TabTopic {
		// Stopping consumption pauses sampling and clears the topic ring.
		s.pauseTopicViz(tabID, tab.ProfileID, tab.Topic)
		s.MemoryScheduler().Unpin(tab.ProfileID, MemoryPinTailPrefix+tabID)
	}
	// Stopping the stream releases its kgo buffers and pending batches. Only
	// a window holding a meaningful payload triggers the delayed trim.
	MaybeScheduleMemoryTrim(topicRetainedBytes(d))
}

// stopAllTails ends every active live tail. Called before disconnect,
// reconnect or delete so no background poll loop outlives its connection.
func (s *AppState) stopAllTails() {
	for id, d := range s.topicData {
		if d.TailRunning.Peek() || d.tailCancel != nil {
			s.StopTail(id)
		}
	}
}

// stopTailsFor ends live tails whose tab belongs to one profile.
func (s *AppState) stopTailsFor(profileID string) {
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID != profileID {
			continue
		}
		if d, ok := s.topicData[t.ID]; ok && (d.TailRunning.Peek() || d.tailCancel != nil) {
			s.StopTail(t.ID)
		}
	}
}

// MessageKey uniquely identifies a fetched record within its tab.
func MessageKey(m kafka.MessageRecord) string {
	return fmt.Sprintf("%d-%d", m.Partition, m.Offset)
}

// appendSearchText appends the haystack searched by both keyword and regex
// filters: raw and preview forms of Key/Value plus every header key/value.
func appendSearchText(buf []byte, m kafka.MessageRecord) []byte {
	buf = append(buf, m.KeyPreview...)
	buf = append(buf, '\n')
	buf = append(buf, m.Key...)
	buf = append(buf, '\n')
	buf = append(buf, m.ValPreview...)
	buf = append(buf, '\n')
	buf = append(buf, m.Value...)
	for _, h := range m.Headers {
		buf = append(buf, '\n')
		buf = append(buf, h.Key...)
		buf = append(buf, '=')
		buf = append(buf, h.Value...)
	}
	return buf
}

// messageSearchText builds the haystack searched by both keyword and regex
// filters: raw and preview forms of Key/Value plus every header key/value.
func messageSearchText(m kafka.MessageRecord) string {
	size := len(m.KeyPreview) + len(m.Key) + len(m.ValPreview) + len(m.Value) + 8
	for _, h := range m.Headers {
		size += len(h.Key) + len(h.Value) + 2
	}
	buf := appendSearchText(make([]byte, 0, size), m)
	return string(buf)
}

// ContainsFold reports whether s contains lowerNeedle, comparing ASCII letters
// case-insensitively without allocating. lowerNeedle must already be
// lower-cased (and trimmed) by the caller; non-ASCII needles fall back to
// strings.ToLower for full Unicode case folding.
func ContainsFold(s, lowerNeedle string) bool {
	if lowerNeedle == "" {
		return true
	}
	for i := 0; i < len(lowerNeedle); i++ {
		if lowerNeedle[i] >= 0x80 {
			return strings.Contains(strings.ToLower(s), lowerNeedle)
		}
	}
	return indexFoldASCII(s, lowerNeedle) >= 0
}

// indexFoldASCII finds the first ASCII case-insensitive occurrence of
// lowerNeedle in s. Multi-byte UTF-8 bytes are all >= 0x80 and can never match
// an ASCII needle byte, so scanning bytes directly is safe for any haystack.
func indexFoldASCII(s, lowerNeedle string) int {
	n := len(lowerNeedle)
	if n == 0 {
		return 0
	}
	if n > len(s) {
		return -1
	}
	first := lowerNeedle[0]
	for i := 0; i+n <= len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		j := 1
		for ; j < n; j++ {
			b := s[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != lowerNeedle[j] {
				break
			}
		}
		if j == n {
			return i
		}
	}
	return -1
}

// messageMatchesLower matches one record against a keyword that is already
// trimmed and lower-cased. Field-by-field matching avoids building the joined
// haystack; keywords that could span the '\n' or '=' separators fall back to
// the combined text so matching semantics stay identical.
func messageMatchesLower(m kafka.MessageRecord, q string) bool {
	if q == "" {
		return true
	}
	if strings.ContainsAny(q, "\n=") {
		return ContainsFold(messageSearchText(m), q)
	}
	if ContainsFold(m.KeyPreview, q) || containsFoldBytes(m.Key, q) ||
		ContainsFold(m.ValPreview, q) || containsFoldBytes(m.Value, q) {
		return true
	}
	for _, h := range m.Headers {
		if ContainsFold(h.Key, q) || containsFoldBytes(h.Value, q) {
			return true
		}
	}
	return false
}

// containsFoldBytes is the []byte variant of ContainsFold for raw Key/Value
// and header values, avoiding a string allocation per message.
func containsFoldBytes(s []byte, lowerNeedle string) bool {
	if lowerNeedle == "" || len(s) == 0 {
		return lowerNeedle == ""
	}
	for i := 0; i < len(lowerNeedle); i++ {
		if lowerNeedle[i] >= 0x80 {
			return strings.Contains(strings.ToLower(string(s)), lowerNeedle)
		}
	}
	return indexFoldASCIIBytes(s, lowerNeedle) >= 0
}

func indexFoldASCIIBytes(s []byte, lowerNeedle string) int {
	n := len(lowerNeedle)
	if n == 0 {
		return 0
	}
	if n > len(s) {
		return -1
	}
	first := lowerNeedle[0]
	for i := 0; i+n <= len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != first {
			continue
		}
		j := 1
		for ; j < n; j++ {
			b := s[i+j]
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if b != lowerNeedle[j] {
				break
			}
		}
		if j == n {
			return i
		}
	}
	return -1
}

// MessageMatches reports whether a record contains the given keyword. It
// searches the raw and preview forms of Key/Value and all header keys/values.
func MessageMatches(m kafka.MessageRecord, keyword string) bool {
	q := strings.ToLower(strings.TrimSpace(keyword))
	if q == "" {
		return true
	}
	return messageMatchesLower(m, q)
}

// FilterMessages keeps only records matching keyword, preserving order.
func FilterMessages(msgs []kafka.MessageRecord, keyword string) []kafka.MessageRecord {
	q := strings.ToLower(strings.TrimSpace(keyword))
	if q == "" {
		return msgs
	}
	return filterMessagesLower(msgs, q)
}

func filterMessagesLower(msgs []kafka.MessageRecord, q string) []kafka.MessageRecord {
	// Start small so a filter that matches few records does not allocate a
	// full-length slice mirroring every previewed message.
	out := make([]kafka.MessageRecord, 0, min(len(msgs), 64))
	for _, m := range msgs {
		if messageMatchesLower(m, q) {
			out = append(out, m)
		}
	}
	return out
}

// The compiled regexp cache keeps repeated filtering of the same expression
// (for example every live-tail flush or every fetched-message update) from
// paying regexp.Compile on the UI thread. It is bounded and cleared when full
// so arbitrary user input cannot grow it without limit.
var (
	filterRegexMu    sync.Mutex
	filterRegexCache = map[string]*regexp.Regexp{}
)

const maxFilterRegexCache = 64

func compiledFilterRegex(expr string) (*regexp.Regexp, error) {
	filterRegexMu.Lock()
	if re := filterRegexCache[expr]; re != nil {
		filterRegexMu.Unlock()
		return re, nil
	}
	filterRegexMu.Unlock()
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, err
	}
	filterRegexMu.Lock()
	if len(filterRegexCache) >= maxFilterRegexCache {
		filterRegexCache = map[string]*regexp.Regexp{}
	}
	filterRegexCache[expr] = re
	filterRegexMu.Unlock()
	return re, nil
}

// CompileFilter compiles the filter expression for the given mode. Keyword
// mode is case-insensitive substring matching and needs no regexp; regex mode
// compiles (or returns the cached) Go regular expression and returns a
// friendly error on failure. An empty expression returns a nil regexp and no
// error (no filtering).
func CompileFilter(expr, mode string) (*regexp.Regexp, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, nil
	}
	if mode != FilterRegex {
		return nil, nil
	}
	re, err := compiledFilterRegex(expr)
	if err != nil {
		return nil, fmt.Errorf(tr("正则表达式无效：%w"), err)
	}
	return re, nil
}

// FilterMessagesMode applies either keyword or regex filtering. It returns
// the filtered records, the compiled regexp (for callers that cache it) and
// an error for an invalid regex. On error the caller should keep the previous
// result and surface the message.
func FilterMessagesMode(msgs []kafka.MessageRecord, expr, mode string) ([]kafka.MessageRecord, *regexp.Regexp, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return msgs, nil, nil
	}
	if mode != FilterRegex {
		return filterMessagesLower(msgs, strings.ToLower(trimmed)), nil, nil
	}
	re, err := compiledFilterRegex(trimmed)
	if err != nil {
		return msgs, nil, fmt.Errorf(tr("正则表达式无效：%w"), err)
	}
	return filterMessagesRegex(msgs, re), re, nil
}

// FilterMessagesModeContext is FilterMessagesMode with cancellation for large
// windows filtered off the UI thread. It checks ctx while scanning and between
// parallel chunks so superseded filter edits stop promptly.
func FilterMessagesModeContext(ctx context.Context, msgs []kafka.MessageRecord, expr, mode string) ([]kafka.MessageRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return msgs, nil
	}
	if mode != FilterRegex {
		return filterMessagesLowerContext(ctx, msgs, strings.ToLower(trimmed))
	}
	re, err := compiledFilterRegex(trimmed)
	if err != nil {
		return nil, fmt.Errorf(tr("正则表达式无效：%w"), err)
	}
	return filterMessagesRegexContext(ctx, msgs, re)
}

func filterMessagesLowerContext(ctx context.Context, msgs []kafka.MessageRecord, q string) ([]kafka.MessageRecord, error) {
	out := make([]kafka.MessageRecord, 0, min(len(msgs), 64))
	for i, m := range msgs {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		if messageMatchesLower(m, q) {
			out = append(out, m)
		}
	}
	return out, nil
}

// filterMessagesRegex applies a compiled regexp to every record while
// preserving order. Large windows are split into bounded chunks so multiple
// cores can be used; the per-worker scratch buffer keeps allocations minimal.
func filterMessagesRegex(msgs []kafka.MessageRecord, re *regexp.Regexp) []kafka.MessageRecord {
	out, _ := filterMessagesRegexContext(context.Background(), msgs, re)
	return out
}

func filterMessagesRegexContext(ctx context.Context, msgs []kafka.MessageRecord, re *regexp.Regexp) ([]kafka.MessageRecord, error) {
	if len(msgs) == 0 {
		return nil, nil
	}
	workers := 1
	if len(msgs) >= 2048 {
		if procs := runtime.GOMAXPROCS(0); procs > 1 {
			workers = min(procs, 8)
		}
	}
	if workers <= 1 {
		out := make([]kafka.MessageRecord, 0, min(len(msgs), 64))
		buf := make([]byte, 0, 256)
		for i, m := range msgs {
			if i%256 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			buf = appendSearchText(buf[:0], m)
			if re.Match(buf) {
				out = append(out, m)
			}
		}
		return out, nil
	}
	chunk := (len(msgs) + workers - 1) / workers
	parts := make([][]kafka.MessageRecord, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * chunk
		if start >= len(msgs) {
			break
		}
		end := min(start+chunk, len(msgs))
		wg.Add(1)
		go func(idx int, slice []kafka.MessageRecord) {
			defer wg.Done()
			out := make([]kafka.MessageRecord, 0, min(len(slice), 64))
			buf := make([]byte, 0, 256)
			for i, m := range slice {
				if i%256 == 0 && ctx.Err() != nil {
					return
				}
				buf = appendSearchText(buf[:0], m)
				if re.Match(buf) {
					out = append(out, m)
				}
			}
			parts[idx] = out
		}(w, msgs[start:end])
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	total := 0
	for _, p := range parts {
		total += len(p)
	}
	out := make([]kafka.MessageRecord, 0, total)
	for _, p := range parts {
		out = append(out, p...)
	}
	return out, nil
}

// maxKafkaInt32 is the largest positive value of a Kafka int32 partition /
// count field. Parsing helpers reject larger input instead of wrapping when
// converting from int64.
const maxKafkaInt32 = int64(^uint32(0) >> 1)

// ParsePartition parses a non-negative Kafka partition input with the same
// signed 32-bit range as the Kafka protocol partition field (INT32,
// 0..2147483647). Out-of-range input, including values above INT32, is
// rejected before conversion so it can never wrap into a valid partition.
func ParsePartition(raw string) (int32, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New(tr("分区选择无效"))
	}
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil || n < 0 {
		return 0, errors.New(tr("分区选择无效"))
	}
	return int32(n), nil
}

// BuildFetchRequest turns the topic tab's form signals into a FetchRequest.
func BuildFetchRequest(topic string, d *TopicData) (kafka.FetchRequest, error) {
	req := kafka.FetchRequest{
		Topic:     topic,
		Partition: -1,
		Limit:     100,
	}
	if ps := strings.TrimSpace(d.FetchPartition.Peek()); ps != "" {
		part, err := ParsePartition(ps)
		if err != nil {
			return req, err
		}
		req.Partition = part
	}
	switch kafka.StartMode(d.FetchStart.Peek()) {
	case kafka.StartEarliest:
		req.Start = kafka.StartEarliest
	case kafka.StartOffset:
		req.Start = kafka.StartOffset
		v, err := parseInt64Field(d.FetchOffset.Peek(), tr("指定 Offset"))
		if err != nil {
			return req, err
		}
		if v < 0 {
			return req, errors.New(tr("指定 Offset 不能为负数"))
		}
		req.Offset = v
	case kafka.StartTimestamp:
		req.Start = kafka.StartTimestamp
		ts, err := ParseTimestampField(d.FetchTimestamp.Peek())
		if err != nil {
			return req, err
		}
		req.TimestampMs = ts
	default:
		req.Start = kafka.StartLatest
	}
	if s := strings.TrimSpace(d.FetchLimit.Peek()); s != "" {
		n, err := parseInt64Field(s, tr("拉取条数"))
		if err != nil {
			return req, err
		}
		if n < 1 || n > MaxFetchLimit {
			return req, fmt.Errorf(tr("拉取条数需在 1–%d 之间"), MaxFetchLimit)
		}
		req.Limit = int(n)
	}
	if d.MessageFilter != nil && d.FilterMode != nil {
		matcher, err := compileFetchMatcher(d.MessageFilter.Peek(), d.FilterMode.Peek())
		if err != nil {
			return req, err
		}
		req.Match = matcher
	}
	return req, nil
}

func parseInt64Field(raw, name string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf(tr("%s 需要填写整数"), name)
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf(tr("%s 需要填写整数"), name)
	}
	return v, nil
}

// ParseTimestampField accepts a millisecond epoch number or an RFC3339 /
// "2006-01-02 15:04:05" local time string.
func ParseTimestampField(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New(tr("请填写时间戳（毫秒）或时间，例如 2026-01-02 15:04:05"))
	}
	if v, err := parseInt64Field(s, tr("时间戳")); err == nil {
		return v, nil
	}
	layouts := []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02"}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, errors.New(tr("时间格式无效：请填写毫秒时间戳，或 2026-01-02 15:04:05 / RFC3339"))
}

// SendMessage sends the composer's message(s) to the tab's topic.
func (s *AppState) SendMessage(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.Sending.Peek() {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		d.SendResult.Set(tr("发送失败：当前连接已断开，请重新连接"))
		return
	}
	if s.writeBlocked(c, p, kafka.WriteSendMessage) {
		d.SendResult.Set(tr("只读模式已开启，禁止发送消息"))
		return
	}
	req, err := BuildProduceRequest(tab.Topic, d)
	if err != nil {
		d.SendResult.Set(tr("发送失败：") + err.Error())
		return
	}
	endWork := s.BeginMemoryWork(p.ID, "send")
	d.Sending.Set(true)
	d.SendResult.Set("")
	s.Debugf("send", tr("发送消息 %s（分区=%d 条数=%d）"), tab.Topic, req.Partition, req.Count)
	s.RunProfileAsync(c, p.ID, 45*time.Second, func(ctx context.Context) ([]kafka.ProduceResult, error) {
		return kafka.ProduceMessages(ctx, p, req)
	}, func(results []kafka.ProduceResult, err error) {
		endWork()
		d.Sending.Set(false)
		auditDetail := fmt.Sprintf("partition=%d count=%d", req.Partition, req.Count)
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("send", tr("发送消息失败 %s：%s"), tab.Topic, msg)
			s.auditWrite(p, string(kafka.WriteSendMessage), "topic", tab.Topic, AuditResultFailed, auditDetail, err)
			d.SendResult.Set(tr("发送失败：") + msg)
			c.AddToast(ui.Toast{Title: tr("发送失败"), Description: msg, Type: "error"})
			return
		}
		s.auditWrite(p, string(kafka.WriteSendMessage), "topic", tab.Topic, AuditResultOK, auditDetail, nil)
		s.Debugf("send", tr("发送消息成功 %s：%d 条"), tab.Topic, len(results))
		if len(results) == 1 {
			r := results[0]
			d.SendResult.Set(fmt.Sprintf(tr("发送成功：partition=%d offset=%d"), r.Partition, r.Offset))
		} else {
			var parts []string
			for _, r := range results {
				parts = append(parts, fmt.Sprintf("p%d@%d", r.Partition, r.Offset))
			}
			d.SendResult.Set(fmt.Sprintf(tr("批量发送成功 %d 条：%s"), len(results), strings.Join(parts, ", ")))
		}
		c.AddToast(ui.Toast{Title: tr("消息已发送"), Description: d.SendResult.Peek()})
	})
}

// BuildProduceRequest turns the composer's form signals into a ProduceRequest.
func BuildProduceRequest(topic string, d *TopicData) (kafka.ProduceRequest, error) {
	req := kafka.ProduceRequest{
		Topic:     topic,
		Partition: -1,
		Key:       d.SendKey.Peek(),
		Value:     d.SendValue.Peek(),
		KeyEnc:    kafka.InputEncoding(d.SendKeyEnc.Peek()),
		ValueEnc:  kafka.InputEncoding(d.SendValueEnc.Peek()),
		Count:     1,
	}
	if ps := strings.TrimSpace(d.SendPartition.Peek()); ps != "" {
		part, err := ParsePartition(ps)
		if err != nil {
			return req, err
		}
		req.Partition = part
	}
	if s := strings.TrimSpace(d.SendCount.Peek()); s != "" {
		n, err := parseInt64Field(s, tr("发送条数"))
		if err != nil {
			return req, err
		}
		if n < 1 || n > 1000 {
			return req, errors.New(tr("发送条数需在 1–1000 之间"))
		}
		req.Count = int(n)
	}
	for _, h := range d.SendHeaders.Peek() {
		k := strings.TrimSpace(h.Key.Peek())
		if k == "" {
			continue
		}
		req.Headers = append(req.Headers, kafka.MessageHeader{Key: k, Value: []byte(h.Value.Peek())})
	}
	// Validate encodings early for a clear message.
	if _, err := kafka.EncodeInput(req.Key, req.KeyEnc); err != nil {
		return req, fmt.Errorf("Key：%w", err)
	}
	if _, err := kafka.EncodeInput(req.Value, req.ValueEnc); err != nil {
		return req, fmt.Errorf("Value：%w", err)
	}
	return req, nil
}

// CreateTopic creates a topic on the active profile and refreshes its list.
func (s *AppState) CreateTopic(c *ui.Context, name string, partitions, replication int) {
	s.CreateTopicFor(c, s.ActiveProfileID.Peek(), name, partitions, replication)
}

// CreateTopicFor creates a topic on one explicit profile. Binding every
// mutation to the profile/tab that opened it prevents a stale dialog or a
// profile switch from creating the topic on another cluster.
func (s *AppState) CreateTopicFor(c *ui.Context, profileID, name string, partitions, replication int) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Type: "error"})
		}
		return
	}
	name = strings.TrimSpace(name)
	if name == "" {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("Topic 名称不能为空"), Type: "error"})
		}
		return
	}
	if s.writeBlocked(c, p, kafka.WriteCreateTopic) {
		return
	}
	if partitions < 1 || replication < 1 || int64(partitions) > maxKafkaInt32 || replication > 32767 {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("分区数或副本因子超出允许范围"), Type: "error"})
		}
		return
	}
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) (string, error) {
		err := kafka.CreateTopic(ctx, p, name, int32(partitions), int16(replication))
		return name, err
	}, func(name string, err error) {
		detail := fmt.Sprintf("partitions=%d replication=%d", partitions, replication)
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("topic", tr("创建 Topic 失败 %s：%s"), name, msg)
			s.auditWrite(p, string(kafka.WriteCreateTopic), "topic", name, AuditResultFailed, detail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("创建 Topic 失败"), Description: msg, Type: "error"})
			}
			return
		}
		s.Debugf("topic", tr("创建 Topic 成功 %s"), name)
		s.auditWrite(p, string(kafka.WriteCreateTopic), "topic", name, AuditResultOK, detail, nil)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("已创建 Topic ") + name})
		}
		s.RefreshTopicsFor(c, p.ID)
	})
}

// CreateTopicWithRetention creates a topic and applies retention.ms from the
// given retention period in hours (0 or less keeps the cluster default).
func (s *AppState) CreateTopicWithRetention(c *ui.Context, name string, partitions, replication, retentionHours int) {
	if retentionHours > storage.MaxTopicRetentionHours {
		if c != nil {
			c.AddToast(ui.Toast{Title: fmt.Sprintf(tr("保存周期需为 1–%d 小时的整数"), storage.MaxTopicRetentionHours), Type: "error"})
		}
		return
	}
	var configs map[string]string
	if retentionHours > 0 {
		configs = map[string]string{"retention.ms": strconv.FormatInt(int64(retentionHours)*int64(time.Hour/time.Millisecond), 10)}
	}
	s.CreateTopicWithConfig(c, name, partitions, replication, configs)
}

// CreateTopicWithConfig creates a topic with explicit topic-level configs
// (retention.ms, compression.type, cleanup.policy, min.insync.replicas, ...).
// A nil or empty configs map leaves every setting at the cluster default.
// Read-only connections are blocked by writeBlocked; the create-topic dialog
// adds the production typed confirmation before calling this method.
func (s *AppState) CreateTopicWithConfig(c *ui.Context, name string, partitions, replication int, configs map[string]string) {
	s.CreateTopicWithConfigFor(c, s.ActiveProfileID.Peek(), name, partitions, replication, configs)
}

// CreateTopicWithConfigFor creates a configured topic on one explicit profile.
func (s *AppState) CreateTopicWithConfigFor(c *ui.Context, profileID, name string, partitions, replication int, configs map[string]string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("请先连接集群"), Type: "error"})
		}
		return
	}
	name = strings.TrimSpace(name)
	if name == "" {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("Topic 名称不能为空"), Type: "error"})
		}
		return
	}
	if s.writeBlocked(c, p, kafka.WriteCreateTopic) {
		return
	}
	if partitions < 1 || replication < 1 || int64(partitions) > maxKafkaInt32 || replication > 32767 {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("分区数或副本因子超出允许范围"), Type: "error"})
		}
		return
	}
	cfg := make(map[string]string, len(configs))
	for k, v := range configs {
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k != "" && v != "" {
			cfg[k] = v
		}
	}
	if len(cfg) == 0 {
		cfg = nil
	}
	endWork := s.BeginMemoryWork(p.ID, "create-topic")
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) (string, error) {
		err := kafka.CreateTopicWithConfig(ctx, p, name, int32(partitions), int16(replication), cfg)
		return name, err
	}, func(name string, err error) {
		endWork()
		detail := fmt.Sprintf("partitions=%d replication=%d configs=%d", partitions, replication, len(cfg))
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("topic", tr("创建 Topic 失败 %s：%s"), name, msg)
			s.auditWrite(p, string(kafka.WriteCreateTopic), "topic", name, AuditResultFailed, detail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("创建 Topic 失败"), Description: msg, Type: "error"})
			}
			return
		}
		s.Debugf("topic", tr("创建 Topic 成功 %s"), name)
		s.auditWrite(p, string(kafka.WriteCreateTopic), "topic", name, AuditResultOK, detail, nil)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("已创建 Topic ") + name})
			s.RefreshTopicsFor(c, p.ID)
		}
	})
}

// CloseTabsToLeft closes every tab left of tabID, keeping tabID and tabs to
// its right. If the active tab was closed, tabID becomes active.
func (s *AppState) CloseTabsToLeft(tabID string) { s.closeTabsAround(tabID, true) }

// CloseTabsToRight closes every tab right of tabID, keeping tabs to its left
// and tabID itself. If the active tab was closed, tabID becomes active.
func (s *AppState) CloseTabsToRight(tabID string) { s.closeTabsAround(tabID, false) }

func (s *AppState) closeTabsAround(tabID string, left bool) {
	tabs := s.Tabs.Peek()
	idx := -1
	for i, t := range tabs {
		if t.ID == tabID {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	closing := map[string]bool{}
	for i, t := range tabs {
		if (left && i < idx) || (!left && i > idx) {
			closing[t.ID] = true
		}
	}
	if len(closing) == 0 {
		return
	}
	kept := make([]WorkspaceTab, 0, len(tabs)-len(closing))
	for _, t := range tabs {
		if closing[t.ID] {
			s.DropTopicData(t.ID)
			s.dropTabKindData(t)
			continue
		}
		kept = append(kept, t)
	}
	s.Tabs.Set(kept)
	if closing[s.ActiveTabID.Peek()] {
		if t, ok := s.TabByID(tabID); ok && t.ProfileID != "" && t.ProfileID != s.ActiveProfileID.Peek() {
			if _, ok := s.connectedProfile(t.ProfileID); ok {
				s.SetActiveProfile(nil, t.ProfileID)
			}
		}
		s.setActiveTabCell(tabID)
	}
}

// DeleteTopic deletes a topic on the active profile, closes its tab and
// refreshes the list.
func (s *AppState) DeleteTopic(c *ui.Context, topic string) {
	s.DeleteTopicFor(c, s.ActiveProfileID.Peek(), topic)
}

// DeleteTopicFor deletes a topic on one explicit profile. The target cluster
// is captured by the caller (for example a Topic tab's ProfileID) and never
// re-resolved from whichever connection happens to be active at confirmation
// time, so a stale dialog or profile switch cannot delete a same-named topic
// on another cluster.
func (s *AppState) DeleteTopicFor(c *ui.Context, profileID, topic string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	if s.writeBlocked(c, p, kafka.WriteDeleteTopic) {
		return
	}
	endWork := s.BeginMemoryWork(p.ID, "delete-topic")
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) (string, error) {
		err := kafka.DeleteTopic(ctx, p, topic)
		return topic, err
	}, func(topic string, err error) {
		endWork()
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("topic", tr("删除 Topic 失败 %s：%s"), topic, msg)
			s.auditWrite(p, string(kafka.WriteDeleteTopic), "topic", topic, AuditResultFailed, "", err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("删除 Topic 失败"), Description: msg, Type: "error"})
			}
			return
		}
		s.Debugf("topic", tr("删除 Topic 成功 %s"), topic)
		s.auditWrite(p, string(kafka.WriteDeleteTopic), "topic", topic, AuditResultOK, "", nil)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("已删除 Topic ") + topic})
		}
		for _, t := range s.Tabs.Peek() {
			if t.Kind == TabTopic && t.Topic == topic && t.ProfileID == p.ID {
				s.CloseTab(t.ID)
			}
		}
		s.RefreshTopicsFor(c, p.ID)
	})
}

// AddPartitions increases the partition count of the tab's topic and refreshes
// the topic list so the new partitions appear in the watermark table.
func (s *AppState) AddPartitions(c *ui.Context, tabID string, total int) {
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		c.AddToast(ui.Toast{Title: tr("当前连接已断开，请重新连接"), Type: "error"})
		return
	}
	if s.writeBlocked(c, p, kafka.WriteAddPartitions) {
		return
	}
	if total <= 0 || int64(total) > maxKafkaInt32 {
		c.AddToast(ui.Toast{Title: tr("分区总数必须为正整数"), Type: "error"})
		return
	}
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) (int, error) {
		return total, kafka.AddPartitions(ctx, p, tab.Topic, int32(total))
	}, func(total int, err error) {
		detail := fmt.Sprintf("partitions=%d", total)
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("topic", tr("增加分区失败 %s：%s"), tab.Topic, msg)
			s.auditWrite(p, string(kafka.WriteAddPartitions), "topic", tab.Topic, AuditResultFailed, detail, err)
			c.AddToast(ui.Toast{Title: tr("增加分区失败"), Description: msg, Type: "error"})
			return
		}
		s.Debugf("topic", tr("增加分区成功 %s：共 %d 个分区"), tab.Topic, total)
		s.auditWrite(p, string(kafka.WriteAddPartitions), "topic", tab.Topic, AuditResultOK, detail, nil)
		c.AddToast(ui.Toast{Title: fmt.Sprintf(tr("已增加分区：%s 现有 %d 个分区"), tab.Topic, total)})
		s.RefreshTopicsFor(c, p.ID)
	})
}

// DeleteRecords deletes records before a given offset for one partition
// (partition >= 0) or every partition (partition < 0), then refreshes the
// topic list.
func (s *AppState) DeleteRecords(c *ui.Context, tabID string, partition int32, before int64) {
	tab, ok := s.TabByID(tabID)
	if !ok || tab.Kind != TabTopic {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	if s.ConnStateOf(p.ID).Status != StatusConnected {
		c.AddToast(ui.Toast{Title: tr("当前连接已断开，请重新连接"), Type: "error"})
		return
	}
	if s.writeBlocked(c, p, kafka.WriteDeleteRecords) {
		return
	}
	if before < 0 {
		c.AddToast(ui.Toast{Title: tr("删除位点不能为负数"), Type: "error"})
		return
	}
	s.Debugf("topic", tr("删除记录 %s：分区=%d 位点<%d"), tab.Topic, partition, before)
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) ([]kafka.DeleteRecordsResult, error) {
		return kafka.DeleteRecords(ctx, p, kafka.DeleteRecordsRequest{Topic: tab.Topic, Partition: partition, Before: before})
	}, func(results []kafka.DeleteRecordsResult, err error) {
		detail := fmt.Sprintf("partition=%d before=%d", partition, before)
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("topic", tr("删除记录失败 %s：%s"), tab.Topic, msg)
			s.auditWrite(p, string(kafka.WriteDeleteRecords), "topic", tab.Topic, AuditResultFailed, detail, err)
			c.AddToast(ui.Toast{Title: tr("删除记录失败"), Description: msg, Type: "error"})
			return
		}
		failed := 0
		for _, r := range results {
			if r.Error != "" {
				failed++
			}
		}
		auditResult := AuditResultOK
		var auditErr error
		if failed > 0 {
			auditResult = AuditResultFailed
			auditErr = fmt.Errorf("%d/%d partitions failed", failed, len(results))
		}
		s.auditWrite(p, string(kafka.WriteDeleteRecords), "topic", tab.Topic, auditResult, detail, auditErr)
		s.Debugf("topic", tr("删除记录完成 %s：%d 个分区，失败 %d"), tab.Topic, len(results), failed)
		if failed > 0 {
			c.AddToast(ui.Toast{Title: fmt.Sprintf(tr("删除记录部分失败（%d/%d）"), failed, len(results)), Type: "error"})
		} else {
			c.AddToast(ui.Toast{Title: fmt.Sprintf(tr("已删除 %d 个分区的记录"), len(results))})
		}
		s.RefreshTopicsFor(c, p.ID)
	})
}

// LoadGroups refreshes the consumer group list of the active profile and
// selects the first group (or reloads the current selection's detail).
func (s *AppState) LoadGroups(c *ui.Context) {
	id := s.ActiveProfileID.Peek()
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.LoadGroupsFor(c, id)
}

// LoadGroupsFor refreshes the consumer group list of one connected profile
// into that profile's own groups state.
func (s *AppState) LoadGroupsFor(c *ui.Context, id string) {
	p, ok := s.connectedProfile(id)
	if !ok {
		return
	}
	gd := s.Runtime(id).Groups
	if gd.Loading.Peek() {
		return
	}
	s.hydrateLagSnapshots(id, gd)
	gd.Loading.Set(true)
	gd.Err.Set("")
	rt := s.Runtime(id)
	s.RunProfileAsync(c, id, 35*time.Second, func(ctx context.Context) ([]kafka.GroupSummary, error) {
		if cl, release, ok := rt.clientPool.borrowShared(); ok {
			defer release()
			return kafka.ListGroupsWithClient(ctx, cl)
		}
		return kafka.ListGroups(ctx, p)
	}, func(groups []kafka.GroupSummary, err error) {
		gd.Loading.Set(false)
		gd.Loaded.Set(true)
		if err != nil {
			msg := kafka.FriendlyError(err)
			gd.Err.Set(msg)
			s.Debugf("groups", tr("加载消费组失败：%s"), msg)
			s.Debugf("groups", "raw ListGroups error: %v", err)
			return
		}
		s.Debugf("groups", tr("加载消费组成功：%d 个"), len(groups))
		now := time.Now()
		for _, g := range groups {
			gd.Heartbeat.Record(g.Group, now, g.TotalLag, 0, false)
		}
		gd.HeartbeatTick.Set(gd.HeartbeatTick.Peek() + 1)
		gd.Groups.Set(groups)
		gd.GroupsProfile.Set(id)
		sel := gd.SelectedGroup.Peek()
		stillThere := false
		for _, g := range groups {
			if g.Group == sel {
				stillThere = true
				break
			}
		}
		if !stillThere {
			if len(groups) > 0 {
				// The groups view watches SelectedGroup and loads the detail.
				gd.SelectedGroup.Set(groups[0].Group)
			} else {
				gd.SelectedGroup.Set("")
				gd.Detail.Set(nil)
				gd.DetailErr.Set("")
			}
			return
		}
		// The selection survived a refresh: reload its detail too.
		s.LoadGroupDetailFor(c, id, sel)
	})
}

// LoadGroupDetail fetches members and partition lag for one group of the
// active profile.
func (s *AppState) LoadGroupDetail(c *ui.Context, group string) {
	id := s.ActiveProfileID.Peek()
	if id == "" || s.ConnStateOf(id).Status != StatusConnected {
		return
	}
	s.LoadGroupDetailFor(c, id, group)
}

// LoadGroupDetailFor fetches members and partition lag for one group of the
// given connected profile.
func (s *AppState) LoadGroupDetailFor(c *ui.Context, id, group string) {
	p, ok := s.connectedProfile(id)
	if !ok || group == "" {
		return
	}
	gd := s.Runtime(id).Groups
	s.hydrateLagSnapshots(id, gd)
	if old := gd.SelectedGroup.Peek(); old != "" && old != group {
		// Switching consumer groups clears the previous group's sample ring.
		s.clearGroupViz(id, old)
		gd.LagSelected.Set("")
	}
	gd.detailSeq++
	seq := gd.detailSeq
	gd.SelectedGroup.Set(group)
	gd.DetailLoading.Set(true)
	gd.DetailErr.Set("")
	rt := s.Runtime(id)
	s.RunProfileAsync(c, id, 35*time.Second, func(ctx context.Context) (*kafka.GroupDetail, error) {
		if cl, release, ok := rt.clientPool.borrowShared(); ok {
			defer release()
			return kafka.GetGroupDetailWithClient(ctx, cl, group)
		}
		return kafka.GetGroupDetail(ctx, p, group)
	}, func(detail *kafka.GroupDetail, err error) {
		if seq != gd.detailSeq || gd.SelectedGroup.Peek() != group {
			return // stale response
		}
		gd.DetailLoading.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("groups", tr("加载消费组详情失败 %s：%s"), group, msg)
			s.Debugf("groups", "raw GetGroupDetail error group=%s: %v", group, err)
			gd.Detail.Set(nil)
			gd.DetailErr.Set(msg)
			return
		}
		s.Debugf("groups", tr("加载消费组详情成功 %s：成员=%d 分区=%d 总积压=%d"),
			group, len(detail.Members), len(detail.Partitions), detail.TotalLag)
		// Record a heartbeat sample for the Lag/TPS sparkline. Committed
		// offsets are summed only when at least one partition has a
		// committed offset so TPS stays unknown otherwise.
		var committed int64
		hasCommitted := false
		for _, pl := range detail.Partitions {
			if pl.Current >= 0 {
				committed += pl.Current
				hasCommitted = true
			}
		}
		gd.Heartbeat.Record(group, time.Now(), detail.TotalLag, committed, hasCommitted)
		gd.HeartbeatTick.Set(gd.HeartbeatTick.Peek() + 1)
		s.recordGroupVizSample(id, group, detail, committed, hasCommitted)
		// Seed per-partition target inputs from the current committed offsets.
		inputs := make(map[string]*ui.Signal[string], len(detail.Partitions))
		for _, pl := range detail.Partitions {
			val := ""
			if pl.Current >= 0 {
				val = strconv.FormatInt(pl.Current, 10)
			}
			inputs[PartitionTargetKey(pl.Topic, pl.Partition)] = ui.NewSignal(val)
		}
		gd.TargetInputs = inputs
		gd.Detail.Set(detail)
		// Seed the modification form with the first topic if empty.
		if len(detail.Partitions) > 0 {
			topics := DetailTopics(detail)
			cur := gd.ResetTopic.Peek()
			if !slices.Contains(topics, cur) {
				gd.ResetTopic.Set(topics[0])
			}
		}
	})
}

// DetailTopics returns the sorted distinct topics in a group detail.
func DetailTopics(d *kafka.GroupDetail) []string {
	if d == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []string
	for _, p := range d.Partitions {
		if !seen[p.Topic] {
			seen[p.Topic] = true
			out = append(out, p.Topic)
		}
	}
	slices.Sort(out)
	return out
}

// ResetGroupOffsets resets the selected group's offsets on the active profile
// and reloads details.
func (s *AppState) ResetGroupOffsets(c *ui.Context, req kafka.ResetRequest) {
	s.ResetGroupOffsetsFor(c, s.ActiveProfileID.Peek(), req)
}

// ResetGroupOffsetsFor resets a consumer group on one explicit profile. The
// target is bound at dialog-open time so same-named groups on other connected
// clusters are never touched after a profile switch.
func (s *AppState) ResetGroupOffsetsFor(c *ui.Context, profileID string, req kafka.ResetRequest) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	if s.writeBlocked(c, p, kafka.WriteResetGroupOffsets) {
		return
	}
	gd := s.Runtime(p.ID).Groups
	if gd.Resetting.Peek() {
		return
	}
	endWork := s.BeginMemoryWork(p.ID, "reset-offsets")
	gd.Resetting.Set(true)
	gd.ResetResult.Set(nil)
	s.Debugf("groups", tr("修改消费组 Offset：组=%s 主题=%s 模式=%s 分区=%v 目标数=%d"),
		req.Group, req.Topic, req.Mode, req.Partitions, len(req.Targets))
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) ([]kafka.ResetPartitionResult, error) {
		return kafka.ResetGroupOffsets(ctx, p, req)
	}, func(results []kafka.ResetPartitionResult, err error) {
		endWork()
		gd.Resetting.Set(false)
		detail := fmt.Sprintf("topic=%s mode=%s partitions=%d targets=%d", req.Topic, req.Mode, len(req.Partitions), len(req.Targets))
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("groups", tr("修改消费组 Offset 失败：%s"), msg)
			s.auditWrite(p, string(kafka.WriteResetGroupOffsets), "consumer_group", req.Group, AuditResultFailed, detail, err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("修改 Offset 失败"), Description: msg, Type: "error"})
			}
			return
		}
		s.Debugf("groups", tr("修改消费组 Offset 完成：%d 个分区"), len(results))
		gd.ResetResult.Set(results)
		failed := 0
		for _, r := range results {
			if r.Error != "" {
				failed++
			}
		}
		auditResult := AuditResultOK
		var auditErr error
		if failed > 0 {
			auditResult = AuditResultFailed
			auditErr = fmt.Errorf("%d/%d partitions failed", failed, len(results))
		}
		s.auditWrite(p, string(kafka.WriteResetGroupOffsets), "consumer_group", req.Group, auditResult, detail, auditErr)
		if c != nil {
			if failed > 0 {
				c.AddToast(ui.Toast{Title: fmt.Sprintf(tr("Offset 修改部分失败（%d/%d）"), failed, len(results)), Type: "error"})
			} else {
				c.AddToast(ui.Toast{Title: fmt.Sprintf(tr("已修改 %d 个分区的 Offset"), len(results))})
			}
		}
		// Reloading the list also reloads the selected group's detail.
		s.LoadGroupsFor(c, p.ID)
	})
}

// DeleteGroup deletes an empty consumer group of the active profile, drops its
// lag baseline and refreshes the group list.
func (s *AppState) DeleteGroup(c *ui.Context, group string) {
	s.DeleteGroupFor(c, s.ActiveProfileID.Peek(), group)
}

// DeleteGroupFor deletes an empty consumer group on one explicit profile.
func (s *AppState) DeleteGroupFor(c *ui.Context, profileID, group string) {
	p, ok := s.connectedProfile(profileID)
	if !ok {
		return
	}
	if s.writeBlocked(c, p, kafka.WriteDeleteGroup) {
		return
	}
	group = strings.TrimSpace(group)
	if group == "" {
		return
	}
	gd := s.Runtime(p.ID).Groups
	s.Debugf("groups", tr("删除消费组 %s"), group)
	s.RunProfileAsync(c, p.ID, 35*time.Second, func(ctx context.Context) (string, error) {
		return group, kafka.DeleteGroup(ctx, p, group)
	}, func(group string, err error) {
		if err != nil {
			msg := kafka.FriendlyError(err)
			s.Debugf("groups", tr("删除消费组失败 %s：%s"), group, msg)
			s.auditWrite(p, string(kafka.WriteDeleteGroup), "consumer_group", group, AuditResultFailed, "", err)
			if c != nil {
				c.AddToast(ui.Toast{Title: tr("删除消费组失败"), Description: msg, Type: "error"})
			}
			return
		}
		s.Debugf("groups", tr("删除消费组成功 %s"), group)
		s.auditWrite(p, string(kafka.WriteDeleteGroup), "consumer_group", group, AuditResultOK, "", nil)
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("已删除消费组 ") + group})
		}
		gd.LagSnapshots.Update(func(m map[string]*kafka.GroupLagSnapshot) map[string]*kafka.GroupLagSnapshot {
			if _, ok := m[group]; !ok {
				return m
			}
			cp := maps.Clone(m)
			delete(cp, group)
			if len(cp) == 0 {
				return nil
			}
			return cp
		})
		s.removeGroupSnapshots(c, p.ID, group)
		if gd.SelectedGroup.Peek() == group {
			gd.Detail.Set(nil)
			gd.DetailErr.Set("")
			gd.SelectedGroup.Set("")
		}
		s.LoadGroupsFor(c, p.ID)
	})
}

// SaveGroupLagSnapshot stores the loaded detail of a group as a new lag
// snapshot. Up to Preferences.EffectiveLagSnapshotKeep() snapshots are kept
// per consumer group and persisted to lag_snapshots.json, so closing the app
// does not lose them; several snapshots allow estimating write / consume
// rates and the time needed to catch up with the backlog.
func (s *AppState) SaveGroupLagSnapshot(c *ui.Context, group string) {
	s.SaveGroupLagSnapshotFor(c, s.ActiveProfileID.Peek(), group)
}

// SaveGroupLagSnapshotFor stores a lag snapshot for group in one explicit
// profile's isolated snapshot state. The caller binds profileID to the source
// tab so a profile switch cannot save under another cluster.
func (s *AppState) SaveGroupLagSnapshotFor(c *ui.Context, profileID, group string) {
	if strings.TrimSpace(profileID) == "" {
		profileID = s.ActiveProfileID.Peek()
	}
	gd := s.GroupsFor(profileID)
	detail := gd.Detail.Peek()
	if detail == nil || detail.Group != group {
		if c != nil {
			c.AddToast(ui.Toast{Title: tr("消费组详情尚未加载"), Type: "error"})
		}
		return
	}
	snap := kafka.SnapshotGroupLag(detail, time.Now())
	keep := s.Prefs.Peek().EffectiveLagSnapshotKeep()
	s.lagSnapshotsMu.Lock()
	if s.lagSnapshots == nil {
		s.lagSnapshots = map[string]map[string][]*kafka.GroupLagSnapshot{}
	}
	if s.lagSnapshots[profileID] == nil {
		s.lagSnapshots[profileID] = map[string][]*kafka.GroupLagSnapshot{}
	}
	list := append(append([]*kafka.GroupLagSnapshot(nil), s.lagSnapshots[profileID][group]...), snap)
	if len(list) > keep {
		list = list[len(list)-keep:]
	}
	s.lagSnapshots[profileID][group] = append([]*kafka.GroupLagSnapshot(nil), list...)
	s.lagSnapshotsMu.Unlock()
	s.refreshGroupSnapshotSignals(profileID, gd)
	s.saveLagSnapshots(c)
	s.Debugf("groups", tr("保存消费组 Lag 快照 %s：总积压=%d 分区=%d 份数=%d/%d"), group, snap.TotalLag, len(snap.Partitions), len(list), keep)
	if c != nil {
		c.AddToast(ui.Toast{
			Title:       tr("已保存 Lag 快照"),
			Description: fmt.Sprintf(tr("%s · 总 Lag %d · %d 个分区"), group, snap.TotalLag, len(snap.Partitions)),
		})
	}
}

// ClearGroupLagSnapshot removes every saved lag snapshot of one consumer
// group of the active profile, both in memory and on disk.
func (s *AppState) ClearGroupLagSnapshot(group string) {
	s.ClearGroupLagSnapshotFor(s.ActiveProfileID.Peek(), group)
}

// ClearGroupLagSnapshotFor removes saved lag snapshots for group in one
// explicit profile's state and persisted snapshot file.
func (s *AppState) ClearGroupLagSnapshotFor(profileID, group string) {
	if group == "" {
		return
	}
	if strings.TrimSpace(profileID) == "" {
		profileID = s.ActiveProfileID.Peek()
	}
	gd := s.GroupsFor(profileID)
	gd.LagSnapshots.Update(func(m map[string]*kafka.GroupLagSnapshot) map[string]*kafka.GroupLagSnapshot {
		if _, ok := m[group]; !ok {
			return m
		}
		cp := maps.Clone(m)
		delete(cp, group)
		if len(cp) == 0 {
			return nil
		}
		return cp
	})
	s.setGroupSnapshots(profileID, group, nil)
	// Keep any snapshot that only exists in the runtime signal (direct signal
	// writes in tests or legacy paths) so clearing one group never drops the
	// others.
	for g, snap := range gd.LagSnapshots.Peek() {
		if g == group || snap == nil {
			continue
		}
		s.lagSnapshotsMu.Lock()
		_, exists := s.lagSnapshots[profileID][g]
		s.lagSnapshotsMu.Unlock()
		if !exists {
			s.setGroupSnapshots(profileID, g, []*kafka.GroupLagSnapshot{snap})
		}
	}
	s.refreshGroupSnapshotSignals(profileID, gd)
	s.saveLagSnapshots(nil)
}
