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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/egoist/mygo/ui"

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
	TabBrokers = "brokers"
	TabTopic   = "topic"
	TabGroups  = "groups"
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

	SelectedKey   *ui.Signal[string]
	MessageFilter *ui.Signal[string]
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
	// Live tail: TailRunning reflects an active follow, TailErr its last error.
	// tailCancel/tailGen are runtime-only (not signals) used to stop the
	// background poll loop and discard posts from a previous session.
	TailRunning *ui.Signal[bool]
	TailErr     *ui.Signal[string]
	tailCancel  context.CancelFunc
	tailGen     int
	// SubTab: 0 partitions, 1 configs, 2 browse messages, 3 send.
	SubTab    *ui.Signal[int]
	ShowParts *ui.Signal[bool]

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
	// encodings are text|hex|base64.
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
	StateFilter   *ui.Signal[string] // "" = all states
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

	detailSeq int
}

// AppState is the whole application model.
type AppState struct {
	Store *storage.Store

	Profiles        *ui.Signal[[]kafka.ClusterProfile]
	ActiveProfileID *ui.Signal[string]
	Prefs           *ui.Signal[storage.Preferences]
	SettingsOpen    *ui.Signal[bool]
	UpdateToken     *ui.Signal[string]
	Update          *UpdateState
	autoCheckOnce   sync.Once

	ConnStates *ui.Signal[map[string]ConnState]

	Brokers       *ui.Signal[[]kafka.BrokerInfo]
	Topics        *ui.Signal[[]kafka.TopicSummary]
	TopicsLoading *ui.Signal[bool]
	TopicsError   *ui.Signal[string]
	TopicsProfile *ui.Signal[string]
	BrokersError  *ui.Signal[string]

	// Cluster health & resource monitoring for the active profile.
	Health        *ui.Signal[*kafka.ClusterHealth]
	HealthLoading *ui.Signal[bool]
	HealthError   *ui.Signal[string]
	healthMu      sync.Mutex
	healthGen     int
	metricsPrev   *kafka.MetricsPrev

	Tabs        *ui.Signal[[]WorkspaceTab]
	ActiveTabID *ui.Signal[string]
	tabSeq      int

	topicData  map[string]*TopicData
	groupsData *GroupsData

	// LoadErr reports a fatal problem loading the config files.
	LoadErr *ui.Signal[string]
}

// New builds the app state from the given store, loading persisted data.
func New(store *storage.Store) *AppState {
	st := &AppState{
		Store:           store,
		Profiles:        ui.NewSignalFunc([]kafka.ClusterProfile{}, nil),
		ActiveProfileID: ui.NewSignal(""),
		Prefs:           ui.NewSignalFunc(storage.Preferences{LastTopic: map[string]string{}}, nil),
		SettingsOpen:    ui.NewSignal(false),
		UpdateToken:     ui.NewSignal(""),
		Update:          newUpdateState(),
		ConnStates:      ui.NewSignalFunc(map[string]ConnState{}, maps.Equal),
		Brokers:         ui.NewSignalFunc([]kafka.BrokerInfo{}, nil),
		Topics:          ui.NewSignalFunc([]kafka.TopicSummary{}, nil),
		TopicsLoading:   ui.NewSignal(false),
		TopicsError:     ui.NewSignal(""),
		TopicsProfile:   ui.NewSignal(""),
		BrokersError:    ui.NewSignal(""),
		Health:          ui.NewSignal[*kafka.ClusterHealth](nil),
		HealthLoading:   ui.NewSignal(false),
		HealthError:     ui.NewSignal(""),
		Tabs:            ui.NewSignalFunc([]WorkspaceTab{}, slices.Equal),
		ActiveTabID:     ui.NewSignal(""),
		LoadErr:         ui.NewSignal(""),
		topicData:       map[string]*TopicData{},
	}
	st.groupsData = newGroupsData()
	if store == nil {
		return st
	}
	data, err := store.Load()
	if err != nil {
		st.LoadErr.Set(err.Error())
		return st
	}
	profiles := make([]kafka.ClusterProfile, len(data.Profiles))
	for i, p := range data.Profiles {
		p.Normalize()
		profiles[i] = p
	}
	st.Profiles.Set(profiles)
	prefs := data.Preferences
	if prefs.LastTopic == nil {
		prefs.LastTopic = map[string]string{}
	}
	st.Prefs.Set(prefs)
	st.UpdateToken.Set(data.UpdateToken)
	if prefs.ActiveProfileID != "" {
		for _, p := range profiles {
			if p.ID == prefs.ActiveProfileID {
				st.ActiveProfileID.Set(prefs.ActiveProfileID)
				break
			}
		}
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
		StateFilter:     ui.NewSignal(""),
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
	}
}

// PartitionTargetKey builds the lookup key of a per-partition target input.
func PartitionTargetKey(topic string, partition int32) string {
	return fmt.Sprintf("%s:%d", topic, partition)
}

// Groups returns the consumer-group tab state, creating it once.
func (s *AppState) Groups() *GroupsData {
	if s.groupsData == nil {
		s.groupsData = newGroupsData()
	}
	return s.groupsData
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
	d := &TopicData{
		Topic:          topic,
		Partitions:     ui.NewSignalFunc([]kafka.PartitionWatermark{}, nil),
		Messages:       ui.NewSignalFunc([]kafka.MessageRecord{}, nil),
		Loading:        ui.NewSignal(false),
		Err:            ui.NewSignal(""),
		Fetched:        ui.NewSignal(false),
		SelectedKey:    ui.NewSignal(""),
		MessageFilter:  ui.NewSignal(""),
		FilterMode:     ui.NewSignal(prefs.EffectiveFilterMode()),
		FilterErr:      ui.NewSignal(""),
		DecodeMode:     ui.NewSignal(DecodeModeIndex(prefs.EffectiveDecodeMode())),
		DetailVisible:  ui.NewSignal(!prefs.HideDetailByDefault),
		DetailTab:      ui.NewSignal(DetailTabMessage),
		TailRunning:    ui.NewSignal(false),
		TailErr:        ui.NewSignal(""),
		SubTab:         ui.NewSignal(0),
		ShowParts:      ui.NewSignal(true),
		Configs:        ui.NewSignalFunc([]kafka.TopicConfig{}, nil),
		ConfigFilter:   ui.NewSignal(""),
		ConfigInputs:   map[string]*ui.Signal[string]{},
		ConfigRemoved:  ui.NewSignalFunc(map[string]bool{}, maps.Equal),
		ConfigEdit:     ui.NewSignal(""),
		ConfigLoading:  ui.NewSignal(false),
		ConfigLoaded:   ui.NewSignal(false),
		ConfigErr:      ui.NewSignal(""),
		ConfigSaving:   ui.NewSignal(false),
		ConfigResult:   ui.NewSignal(""),
		FetchPartition: ui.NewSignal(""),
		FetchStart:     ui.NewSignal(prefs.EffectiveFetchStart()),
		FetchOffset:    ui.NewSignal(""),
		FetchTimestamp: ui.NewSignal(""),
		FetchLimit:     ui.NewSignal(strconv.Itoa(prefs.EffectiveFetchLimit())),
		SendPartition:  ui.NewSignal(""),
		SendKey:        ui.NewSignal(""),
		SendKeyEnc:     ui.NewSignal(string(kafka.EncodingText)),
		SendValue:      ui.NewSignal(""),
		SendValueEnc:   ui.NewSignal(string(kafka.EncodingText)),
		SendCount:      ui.NewSignal("1"),
		SendHeaders:    ui.NewSignalFunc([]HeaderRow{}, nil),
		SendResult:     ui.NewSignal(""),
		Sending:        ui.NewSignal(false),
	}
	s.topicData[tabID] = d
	return d
}

// DropTopicData removes the cached state of a closed tab.
func (s *AppState) DropTopicData(tabID string) {
	if d, ok := s.topicData[tabID]; ok && (d.TailRunning.Peek() || d.tailCancel != nil) {
		s.StopTail(tabID)
	}
	delete(s.topicData, tabID)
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
			c.AddToast(ui.Toast{Title: "保存连接失败", Description: err.Error(), Type: "error"})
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
			c.AddToast(ui.Toast{Title: "保存偏好失败", Description: err.Error(), Type: "error"})
		}
	}
}

// SetActiveProfile selects a profile and persists the choice.
func (s *AppState) SetActiveProfile(c *ui.Context, id string) {
	s.ActiveProfileID.Set(id)
	prefs := s.Prefs.Peek()
	prefs.ActiveProfileID = id
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
}

// UpsertProfile saves a new or edited profile, persists it and updates state.
func (s *AppState) UpsertProfile(c *ui.Context, p kafka.ClusterProfile) {
	p.Normalize()
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	replaced := false
	for i := range profiles {
		if profiles[i].ID == p.ID {
			profiles[i] = p
			replaced = true
			break
		}
	}
	if !replaced {
		profiles = append(profiles, p)
	}
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
	if !replaced || s.ActiveProfileID.Peek() == "" {
		s.SetActiveProfile(c, p.ID)
	}
}

// DuplicateProfile copies a profile with a fresh ID and a "(副本)" name.
func (s *AppState) DuplicateProfile(c *ui.Context, id string) {
	p, ok := s.Profile(id)
	if !ok {
		return
	}
	cp := p.Clone()
	cp.ID = kafka.NewID()
	cp.Name = p.Name + " 副本"
	profiles := append([]kafka.ClusterProfile(nil), s.Profiles.Peek()...)
	profiles = append(profiles, cp)
	s.Profiles.Set(profiles)
	s.SaveProfiles(c)
}

// DeleteProfile removes a profile, its isolated password, its runtime state
// and its tabs. If it was the active connection the workspace is reset so no
// stale brokers, topics or tabs from the deleted cluster remain visible.
func (s *AppState) DeleteProfile(c *ui.Context, id string) {
	s.stopAllTails()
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

	if wasActive {
		s.Brokers.Set(nil)
		s.BrokersError.Set("")
		s.Topics.Set(nil)
		s.TopicsError.Set("")
		s.TopicsProfile.Set("")
		s.groupsData = newGroupsData()
		s.ActiveProfileID.Set("")
		s.resetHealth()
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
		s.SetActiveProfile(c, out[0].ID)
	}
	s.ensureActiveTab()
	if c != nil {
		c.AddToast(ui.Toast{Title: "已删除连接", Description: "连接配置与隔离存储的密码已清理"})
	}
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

// ReconnectCluster reloads the newest persisted profile first (including the
// isolated SASL password, explicit client.id and ExtraProperties) and then
// reconnects. When the profile is already the active connection, open tabs are
// preserved and their watermarks/configs are refreshed.
func (s *AppState) ReconnectCluster(c *ui.Context, id string) {
	p, ok := s.Profile(id)
	if !ok || s.ConnStateOf(id).Status == StatusConnecting {
		return
	}
	s.stopAllTails()
	if s.Store != nil {
		data, err := s.Store.Load()
		if err != nil {
			if c != nil {
				c.AddToast(ui.Toast{Title: "重新加载连接配置失败", Description: err.Error(), Type: "error"})
			}
			return
		}
		for _, saved := range data.Profiles {
			if saved.ID != id {
				continue
			}
			saved.Normalize()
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
	preserve := s.ActiveProfileID.Peek() == id && s.ConnStateOf(id).Status == StatusConnected
	s.connectProfile(c, id, p, preserve)
}

// DisconnectCluster clears the runtime session of one profile while keeping
// its saved configuration. Tabs, brokers, topics and groups of that profile
// are discarded to avoid showing stale data.
func (s *AppState) DisconnectCluster(c *ui.Context, id string) {
	p, ok := s.Profile(id)
	if !ok || s.ConnStateOf(id).Status == StatusConnecting {
		return
	}
	s.stopAllTails()
	s.setConnState(id, ConnState{Status: StatusIdle, Message: "已断开", CheckedAt: time.Now()})
	wasActive := s.ActiveProfileID.Peek() == id
	if wasActive {
		s.Brokers.Set(nil)
		s.BrokersError.Set("")
		s.Topics.Set(nil)
		s.TopicsError.Set("")
		s.TopicsProfile.Set("")
		s.groupsData = newGroupsData()
		s.resetHealth()
	}
	var kept []WorkspaceTab
	for _, t := range s.Tabs.Peek() {
		if t.ProfileID == id {
			s.DropTopicData(t.ID)
			continue
		}
		kept = append(kept, t)
	}
	s.Tabs.Set(kept)
	s.ensureActiveTab()
	if c != nil {
		c.AddToast(ui.Toast{Title: "已断开 " + p.Name, Description: "连接配置仍保留，可随时重新连接"})
	}
}

func (s *AppState) connectProfile(c *ui.Context, id string, p kafka.ClusterProfile, preserveTabs bool) {
	if s.ConnStateOf(id).Status == StatusConnecting {
		return
	}
	s.setConnState(id, ConnState{Status: StatusConnecting, Message: "正在连接…"})
	type result struct {
		test    *kafka.ConnectionTestResult
		brokers []kafka.BrokerInfo
		topics  []kafka.TopicSummary
	}
	RunAsync(c, 45*time.Second, func(ctx context.Context) (result, error) {
		test := kafka.TestConnection(ctx, p)
		if !test.OK {
			return result{test: test}, errors.New(test.Error)
		}
		brokers, err := kafka.Brokers(ctx, p)
		if err != nil {
			return result{test: test}, err
		}
		topics, err := kafka.ListTopics(ctx, p)
		if err != nil {
			return result{test: test}, err
		}
		return result{test: test, brokers: brokers, topics: topics}, nil
	}, func(res result, err error) {
		if err != nil {
			msg := kafka.FriendlyError(err)
			if res.test != nil && res.test.Error != "" {
				msg = res.test.Error
			}
			s.setConnState(id, ConnState{Status: StatusError, Message: msg, CheckedAt: time.Now()})
			title := "连接失败：" + p.Name
			if preserveTabs {
				title = "重新连接失败：" + p.Name
			}
			c.AddToast(ui.Toast{Title: title, Description: msg, Type: "error"})
			return
		}
		s.setConnState(id, ConnState{
			Status: StatusConnected, Message: "已连接", CheckedAt: time.Now(),
			Brokers: res.test.Brokers, Topics: res.test.Topics,
		})
		s.SetActiveProfile(c, id)
		s.Brokers.Set(res.brokers)
		s.BrokersError.Set("")
		s.Topics.Set(res.topics)
		s.TopicsError.Set("")
		s.TopicsProfile.Set(id)
		// Kick off health / disk / metrics collection for the new session.
		s.resetHealth()
		s.RefreshHealth(c)
		summary := fmt.Sprintf("%d 个 Broker，%d 个 Topic", res.test.Brokers, res.test.Topics)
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
				}
				d.ConfigLoaded.Set(false)
				d.Configs.Set(nil)
				d.ConfigInputs = map[string]*ui.Signal[string]{}
				d.ConfigRemoved.Set(map[string]bool{})
				d.ConfigResult.Set("")
			}
			s.LoadGroups(c)
			c.AddToast(ui.Toast{Title: "已重新连接 " + p.Name, Description: summary})
			return
		}
		// First connect or switching profiles: close stale tabs, open overview.
		for _, t := range s.Tabs.Peek() {
			if t.ProfileID != id {
				s.DropTopicData(t.ID)
			}
		}
		s.Tabs.Set(nil)
		s.groupsData = newGroupsData()
		s.OpenBrokersTab(c)
		s.LoadGroups(c) // populate the sidebar tree without opening a tab
		c.AddToast(ui.Toast{Title: "已连接 " + p.Name, Description: summary})
	})
}

// RefreshTopics reloads topics and watermarks for the active profile.
func (s *AppState) RefreshTopics(c *ui.Context) {
	p, ok := s.ActiveProfile()
	if !ok {
		return
	}
	if s.TopicsLoading.Peek() {
		return
	}
	s.TopicsLoading.Set(true)
	s.TopicsError.Set("")
	RunAsync(c, 40*time.Second, func(ctx context.Context) ([]kafka.TopicSummary, error) {
		return kafka.ListTopics(ctx, p)
	}, func(topics []kafka.TopicSummary, err error) {
		s.TopicsLoading.Set(false)
		if err != nil {
			s.TopicsError.Set(kafka.FriendlyError(err))
			return
		}
		s.Topics.Set(topics)
		s.TopicsProfile.Set(p.ID)
		s.RefreshHealth(c)
		// Update partition watermarks of open topic tabs.
		for _, t := range s.Tabs.Peek() {
			if t.Kind != TabTopic || t.ProfileID != p.ID {
				continue
			}
			if d, ok := s.topicData[t.ID]; ok {
				if ts, ok := findTopic(topics, t.Topic); ok {
					d.Partitions.Set(ts.Partitions)
				}
			}
		}
	})
}

// RefreshBrokers reloads broker metadata for the active profile.
func (s *AppState) RefreshBrokers(c *ui.Context) {
	p, ok := s.ActiveProfile()
	if !ok {
		return
	}
	s.BrokersError.Set("")
	RunAsync(c, 25*time.Second, func(ctx context.Context) ([]kafka.BrokerInfo, error) {
		return kafka.Brokers(ctx, p)
	}, func(brokers []kafka.BrokerInfo, err error) {
		if err != nil {
			s.BrokersError.Set(kafka.FriendlyError(err))
			return
		}
		s.Brokers.Set(brokers)
		s.RefreshHealth(c)
	})
}

// resetHealth clears the health snapshot and invalidates in-flight refreshes.
func (s *AppState) resetHealth() {
	s.healthMu.Lock()
	s.healthGen++
	s.metricsPrev = nil
	s.healthMu.Unlock()
	s.Health.Set(nil)
	s.HealthError.Set("")
	s.HealthLoading.Set(false)
}

// RefreshHealth collects cluster health, disk usage and optional host metrics
// for the active profile in the background. DescribeLogDirs and metrics
// failures degrade gracefully inside the snapshot instead of failing it.
func (s *AppState) RefreshHealth(c *ui.Context) {
	p, ok := s.ActiveProfile()
	if !ok || s.HealthLoading.Peek() {
		return
	}
	s.HealthLoading.Set(true)
	s.HealthError.Set("")
	metricsURL := ""
	if s.Prefs != nil {
		metricsURL = s.Prefs.Peek().EffectiveMetricsURL()
	}
	s.healthMu.Lock()
	gen := s.healthGen
	prev := s.metricsPrev
	s.healthMu.Unlock()
	type result struct {
		health *kafka.ClusterHealth
		prev   *kafka.MetricsPrev
	}
	RunAsync(c, 40*time.Second, func(ctx context.Context) (result, error) {
		h, next, err := kafka.CollectHealth(ctx, p, metricsURL, prev)
		if err != nil {
			return result{}, err
		}
		return result{health: h, prev: next}, nil
	}, func(res result, err error) {
		s.healthMu.Lock()
		stale := gen != s.healthGen
		if !stale && res.prev != nil {
			s.metricsPrev = res.prev
		}
		s.healthMu.Unlock()
		if stale {
			return
		}
		s.HealthLoading.Set(false)
		if err != nil {
			s.HealthError.Set(kafka.FriendlyError(err))
			return
		}
		s.Health.Set(res.health)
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
	d.ConfigLoading.Set(true)
	d.ConfigErr.Set("")
	RunAsync(c, 30*time.Second, func(ctx context.Context) ([]kafka.TopicConfig, error) {
		return kafka.DescribeTopicConfigs(ctx, p, tab.Topic)
	}, func(list []kafka.TopicConfig, err error) {
		d.ConfigLoading.Set(false)
		if err != nil {
			d.ConfigErr.Set(kafka.FriendlyError(err))
			return
		}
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
	if err := kafka.ValidateConfigChanges(changes); err != nil {
		d.ConfigResult.Set("保存失败：" + err.Error())
		return
	}
	d.ConfigSaving.Set(true)
	d.ConfigResult.Set("")
	RunAsync(c, 30*time.Second, func(ctx context.Context) (bool, error) {
		return true, kafka.AlterTopicConfigs(ctx, p, tab.Topic, changes)
	}, func(_ bool, err error) {
		d.ConfigSaving.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			d.ConfigResult.Set("保存失败：" + msg)
			c.AddToast(ui.Toast{Title: "保存 Topic 配置失败", Description: msg, Type: "error"})
			return
		}
		d.ConfigResult.Set(fmt.Sprintf("已保存 %d 项配置变更", len(changes)))
		c.AddToast(ui.Toast{Title: "Topic 配置已更新", Description: fmt.Sprintf("%s：%d 项变更", tab.Topic, len(changes))})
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

// OpenBrokersTab opens (or focuses) the cluster overview tab.
func (s *AppState) OpenBrokersTab(c *ui.Context) {
	p, ok := s.ActiveProfile()
	if !ok {
		return
	}
	id := "brokers:" + p.ID
	for _, t := range s.Tabs.Peek() {
		if t.ID == id {
			s.ActiveTabID.Set(id)
			return
		}
	}
	tab := WorkspaceTab{ID: id, Kind: TabBrokers, Title: "集群概览", ProfileID: p.ID}
	s.Tabs.Set(append(append([]WorkspaceTab(nil), s.Tabs.Peek()...), tab))
	s.ActiveTabID.Set(id)
}

// OpenTopicTab opens (or focuses) the single Topic detail tab. Opening a
// different topic replaces it instead of accumulating tabs.
func (s *AppState) OpenTopicTab(c *ui.Context, topic string) {
	p, ok := s.ActiveProfile()
	if !ok {
		c.AddToast(ui.Toast{Title: "请先连接一个集群", Description: "在左侧选择一个连接并点击“连接”"})
		return
	}
	id := "topic:" + p.ID + ":" + topic
	for _, t := range s.Tabs.Peek() {
		if t.ID == id {
			s.ActiveTabID.Set(id)
			return
		}
	}
	kept := make([]WorkspaceTab, 0, len(s.Tabs.Peek()))
	for _, t := range s.Tabs.Peek() {
		if t.Kind == TabTopic {
			s.DropTopicData(t.ID)
			continue
		}
		kept = append(kept, t)
	}
	tab := WorkspaceTab{ID: id, Kind: TabTopic, Title: "Topic · " + topic, Topic: topic, ProfileID: p.ID}
	s.Tabs.Set(append(kept, tab))
	s.ActiveTabID.Set(id)
	d := s.TopicDataFor(id, topic)
	if ts, ok := findTopic(s.Topics.Peek(), topic); ok {
		d.Partitions.Set(ts.Partitions)
	}
	prefs := s.Prefs.Peek()
	prefs.LastTopic[p.ID] = topic
	s.Prefs.Set(prefs)
	s.SavePrefs(c)
	if !d.Fetched.Peek() && !d.Loading.Peek() {
		s.FetchMessages(c, id)
	}
}

// OpenGroupsTab opens (or focuses) the single consumer-group detail tab. A
// group ID may be supplied to select and load its detail directly from the
// sidebar tree.
func (s *AppState) OpenGroupsTab(c *ui.Context, group ...string) {
	p, ok := s.ActiveProfile()
	if !ok {
		c.AddToast(ui.Toast{Title: "请先连接一个集群", Description: "在左侧选择一个连接并点击“连接”"})
		return
	}
	id := "groups:" + p.ID
	wanted := ""
	if len(group) > 0 {
		wanted = strings.TrimSpace(group[0])
	}
	for _, t := range s.Tabs.Peek() {
		if t.ID == id {
			s.ActiveTabID.Set(id)
			if wanted != "" {
				s.LoadGroupDetail(c, wanted)
			} else if !s.Groups().Loaded.Peek() && !s.Groups().Loading.Peek() {
				s.LoadGroups(c)
			}
			return
		}
	}
	kept := make([]WorkspaceTab, 0, len(s.Tabs.Peek()))
	for _, t := range s.Tabs.Peek() {
		if t.Kind == TabGroups {
			continue
		}
		kept = append(kept, t)
	}
	tab := WorkspaceTab{ID: id, Kind: TabGroups, Title: "消费组详情", ProfileID: p.ID}
	s.Tabs.Set(append(kept, tab))
	s.ActiveTabID.Set(id)
	s.groupsData = newGroupsData()
	if wanted != "" {
		s.LoadGroupDetail(c, wanted)
	}
	if !s.Groups().Loaded.Peek() && !s.Groups().Loading.Peek() {
		s.LoadGroups(c)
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
	s.DropTopicData(tabID)
	next := append(append([]WorkspaceTab(nil), tabs[:idx]...), tabs[idx+1:]...)
	s.Tabs.Set(next)
	if s.ActiveTabID.Peek() == tabID {
		if len(next) == 0 {
			s.ActiveTabID.Set("")
		} else if idx < len(next) {
			s.ActiveTabID.Set(next[idx].ID)
		} else {
			s.ActiveTabID.Set(next[len(next)-1].ID)
		}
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
		s.ActiveTabID.Set("")
	} else {
		s.ActiveTabID.Set(tabs[0].ID)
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

// FetchMessages launches a read-only message fetch for a topic tab using the
// tab's form signals.
func (s *AppState) FetchMessages(c *ui.Context, tabID string) {
	tab, ok := s.TabByID(tabID)
	if !ok {
		return
	}
	d := s.TopicDataFor(tabID, tab.Topic)
	if d.Loading.Peek() {
		return
	}
	p, ok := s.Profile(tab.ProfileID)
	if !ok {
		return
	}
	req, err := BuildFetchRequest(tab.Topic, d)
	if err != nil {
		d.Err.Set(err.Error())
		return
	}
	d.Loading.Set(true)
	d.Err.Set("")
	RunAsync(c, 120*time.Second, func(ctx context.Context) ([]kafka.MessageRecord, error) {
		return kafka.FetchMessages(ctx, p, req)
	}, func(msgs []kafka.MessageRecord, err error) {
		d.Loading.Set(false)
		d.Fetched.Set(true)
		if err != nil {
			d.Err.Set(kafka.FriendlyError(err))
			return
		}
		d.Messages.Set(msgs)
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
}

// StartTail begins a live follow on the topic tab. It starts at the current
// end offset of each selected partition and streams newly arriving records
// into d.Messages. Each batch is posted back to the UI thread. No consumer
// group is joined and no offset is committed.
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
	req := kafka.TailRequest{Topic: tab.Topic, Partition: -1, Start: kafka.TailEnd}
	if ps := strings.TrimSpace(d.FetchPartition.Peek()); ps != "" {
		n, err := parseInt64Field(ps, "分区")
		if err != nil || n < 0 {
			d.TailErr.Set("分区选择无效")
			return
		}
		req.Partition = int32(n)
	}

	ctx, cancel := context.WithCancel(context.Background())
	d.tailCancel = cancel
	d.tailGen++
	gen := d.tailGen
	d.TailRunning.Set(true)
	d.TailErr.Set("")
	d.Fetched.Set(true)

	go func() {
		defer cancel()
		stream, err := kafka.StartTailStream(ctx, p, req)
		if err != nil {
			c.Post(func() {
				if gen != d.tailGen {
					return
				}
				d.TailErr.Set(kafka.FriendlyError(err))
				d.TailRunning.Set(false)
			})
			return
		}
		defer stream.Close()
		for {
			batch, err := stream.Poll(ctx)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				c.Post(func() {
					if gen != d.tailGen {
						return
					}
					d.TailErr.Set(kafka.FriendlyError(err))
					d.TailRunning.Set(false)
				})
				return
			}
			if len(batch) == 0 {
				continue
			}
			got := batch
			c.Post(func() {
				if gen != d.tailGen {
					return
				}
				msgs := append(d.Messages.Peek(), got...)
				if len(msgs) > MaxFetchLimit {
					msgs = msgs[len(msgs)-MaxFetchLimit:]
				}
				d.Messages.Set(msgs)
				if d.SelectedKey.Peek() == "" && len(msgs) > 0 {
					d.SelectedKey.Set(MessageKey(msgs[0]))
				}
			})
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

// MessageKey uniquely identifies a fetched record within its tab.
func MessageKey(m kafka.MessageRecord) string {
	return fmt.Sprintf("%d-%d", m.Partition, m.Offset)
}

// messageSearchText builds the haystack searched by both keyword and regex
// filters: raw and preview forms of Key/Value plus every header key/value.
func messageSearchText(m kafka.MessageRecord) string {
	var b strings.Builder
	b.WriteString(m.KeyPreview)
	b.WriteByte('\n')
	b.Write(m.Key)
	b.WriteByte('\n')
	b.WriteString(m.ValPreview)
	b.WriteByte('\n')
	b.Write(m.Value)
	for _, h := range m.Headers {
		b.WriteByte('\n')
		b.WriteString(h.Key)
		b.WriteByte('=')
		b.Write(h.Value)
	}
	return b.String()
}

// MessageMatches reports whether a record contains the given keyword. It
// searches the raw and preview forms of Key/Value and all header keys/values.
func MessageMatches(m kafka.MessageRecord, keyword string) bool {
	q := strings.ToLower(strings.TrimSpace(keyword))
	if q == "" {
		return true
	}
	return strings.Contains(strings.ToLower(messageSearchText(m)), q)
}

// FilterMessages keeps only records matching keyword, preserving order.
func FilterMessages(msgs []kafka.MessageRecord, keyword string) []kafka.MessageRecord {
	if strings.TrimSpace(keyword) == "" {
		return msgs
	}
	out := make([]kafka.MessageRecord, 0, len(msgs))
	for _, m := range msgs {
		if MessageMatches(m, keyword) {
			out = append(out, m)
		}
	}
	return out
}

// CompileFilter compiles the filter expression for the given mode. Keyword
// mode is case-insensitive substring matching and needs no regexp; regex mode
// compiles a Go regular expression and returns a friendly error on failure.
// An empty expression returns a nil regexp and no error (no filtering).
func CompileFilter(expr, mode string) (*regexp.Regexp, error) {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return nil, nil
	}
	if mode != FilterRegex {
		return nil, nil
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("正则表达式无效：%w", err)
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
		return FilterMessages(msgs, trimmed), nil, nil
	}
	re, err := regexp.Compile(trimmed)
	if err != nil {
		return msgs, nil, fmt.Errorf("正则表达式无效：%w", err)
	}
	out := make([]kafka.MessageRecord, 0, len(msgs))
	for _, m := range msgs {
		if re.MatchString(messageSearchText(m)) {
			out = append(out, m)
		}
	}
	return out, re, nil
}

// BuildFetchRequest turns the topic tab's form signals into a FetchRequest.
func BuildFetchRequest(topic string, d *TopicData) (kafka.FetchRequest, error) {
	req := kafka.FetchRequest{
		Topic:     topic,
		Partition: -1,
		Limit:     100,
	}
	if ps := strings.TrimSpace(d.FetchPartition.Peek()); ps != "" {
		n, err := parseInt64Field(ps, "分区")
		if err != nil || n < 0 {
			return req, errors.New("分区选择无效")
		}
		req.Partition = int32(n)
	}
	switch kafka.StartMode(d.FetchStart.Peek()) {
	case kafka.StartEarliest:
		req.Start = kafka.StartEarliest
	case kafka.StartOffset:
		req.Start = kafka.StartOffset
		v, err := parseInt64Field(d.FetchOffset.Peek(), "指定 Offset")
		if err != nil {
			return req, err
		}
		if v < 0 {
			return req, errors.New("指定 Offset 不能为负数")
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
		n, err := parseInt64Field(s, "拉取条数")
		if err != nil {
			return req, err
		}
		if n < 1 || n > MaxFetchLimit {
			return req, fmt.Errorf("拉取条数需在 1–%d 之间", MaxFetchLimit)
		}
		req.Limit = int(n)
	}
	return req, nil
}

func parseInt64Field(raw, name string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("%s 需要填写整数", name)
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s 需要填写整数", name)
	}
	return v, nil
}

// ParseTimestampField accepts a millisecond epoch number or an RFC3339 /
// "2006-01-02 15:04:05" local time string.
func ParseTimestampField(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("请填写时间戳（毫秒）或时间，例如 2026-01-02 15:04:05")
	}
	if v, err := parseInt64Field(s, "时间戳"); err == nil {
		return v, nil
	}
	layouts := []string{time.RFC3339Nano, time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02"}
	for _, layout := range layouts {
		if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
			return t.UnixMilli(), nil
		}
	}
	return 0, errors.New("时间格式无效：请填写毫秒时间戳，或 2026-01-02 15:04:05 / RFC3339")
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
	req, err := BuildProduceRequest(tab.Topic, d)
	if err != nil {
		d.SendResult.Set("发送失败：" + err.Error())
		return
	}
	d.Sending.Set(true)
	d.SendResult.Set("")
	RunAsync(c, 45*time.Second, func(ctx context.Context) ([]kafka.ProduceResult, error) {
		return kafka.ProduceMessages(ctx, p, req)
	}, func(results []kafka.ProduceResult, err error) {
		d.Sending.Set(false)
		if err != nil {
			msg := kafka.FriendlyError(err)
			d.SendResult.Set("发送失败：" + msg)
			c.AddToast(ui.Toast{Title: "发送失败", Description: msg, Type: "error"})
			return
		}
		if len(results) == 1 {
			r := results[0]
			d.SendResult.Set(fmt.Sprintf("发送成功：partition=%d offset=%d", r.Partition, r.Offset))
		} else {
			var parts []string
			for _, r := range results {
				parts = append(parts, fmt.Sprintf("p%d@%d", r.Partition, r.Offset))
			}
			d.SendResult.Set(fmt.Sprintf("批量发送成功 %d 条：%s", len(results), strings.Join(parts, ", ")))
		}
		c.AddToast(ui.Toast{Title: "消息已发送", Description: d.SendResult.Peek()})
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
		n, err := parseInt64Field(ps, "分区")
		if err != nil || n < 0 {
			return req, errors.New("分区选择无效")
		}
		req.Partition = int32(n)
	}
	if s := strings.TrimSpace(d.SendCount.Peek()); s != "" {
		n, err := parseInt64Field(s, "发送条数")
		if err != nil {
			return req, err
		}
		if n < 1 || n > 1000 {
			return req, errors.New("发送条数需在 1–1000 之间")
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

// CreateTopic creates a topic and refreshes the topic list.
func (s *AppState) CreateTopic(c *ui.Context, name string, partitions, replication int) {
	p, ok := s.ActiveProfile()
	if !ok {
		c.AddToast(ui.Toast{Title: "请先连接集群", Type: "error"})
		return
	}
	name = strings.TrimSpace(name)
	if name == "" {
		c.AddToast(ui.Toast{Title: "Topic 名称不能为空", Type: "error"})
		return
	}
	if partitions < 1 || replication < 1 {
		c.AddToast(ui.Toast{Title: "分区数与副本因子必须大于 0", Type: "error"})
		return
	}
	RunAsync(c, 35*time.Second, func(ctx context.Context) (string, error) {
		err := kafka.CreateTopic(ctx, p, name, int32(partitions), int16(replication))
		return name, err
	}, func(name string, err error) {
		if err != nil {
			c.AddToast(ui.Toast{Title: "创建 Topic 失败", Description: kafka.FriendlyError(err), Type: "error"})
			return
		}
		c.AddToast(ui.Toast{Title: "已创建 Topic " + name})
		s.RefreshTopics(c)
	})
}

// DeleteTopic deletes a topic, closes its tab and refreshes the list.
func (s *AppState) DeleteTopic(c *ui.Context, topic string) {
	p, ok := s.ActiveProfile()
	if !ok {
		return
	}
	RunAsync(c, 35*time.Second, func(ctx context.Context) (string, error) {
		err := kafka.DeleteTopic(ctx, p, topic)
		return topic, err
	}, func(topic string, err error) {
		if err != nil {
			c.AddToast(ui.Toast{Title: "删除 Topic 失败", Description: kafka.FriendlyError(err), Type: "error"})
			return
		}
		c.AddToast(ui.Toast{Title: "已删除 Topic " + topic})
		for _, t := range s.Tabs.Peek() {
			if t.Kind == TabTopic && t.Topic == topic && t.ProfileID == p.ID {
				s.CloseTab(t.ID)
			}
		}
		s.RefreshTopics(c)
	})
}

// LoadGroups refreshes the consumer group list and selects the first group
// (or reloads the current selection's detail).
func (s *AppState) LoadGroups(c *ui.Context) {
	p, ok := s.ActiveProfile()
	if !ok {
		return
	}
	gd := s.Groups()
	if gd.Loading.Peek() {
		return
	}
	gd.Loading.Set(true)
	gd.Err.Set("")
	RunAsync(c, 35*time.Second, func(ctx context.Context) ([]kafka.GroupSummary, error) {
		return kafka.ListGroups(ctx, p)
	}, func(groups []kafka.GroupSummary, err error) {
		gd.Loading.Set(false)
		gd.Loaded.Set(true)
		if err != nil {
			gd.Err.Set(kafka.FriendlyError(err))
			return
		}
		gd.Groups.Set(groups)
		gd.GroupsProfile.Set(p.ID)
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
		s.LoadGroupDetail(c, sel)
	})
}

// LoadGroupDetail fetches members and partition lag for one group.
func (s *AppState) LoadGroupDetail(c *ui.Context, group string) {
	p, ok := s.ActiveProfile()
	if !ok || group == "" {
		return
	}
	gd := s.Groups()
	gd.detailSeq++
	seq := gd.detailSeq
	gd.SelectedGroup.Set(group)
	gd.DetailLoading.Set(true)
	gd.DetailErr.Set("")
	RunAsync(c, 35*time.Second, func(ctx context.Context) (*kafka.GroupDetail, error) {
		return kafka.GetGroupDetail(ctx, p, group)
	}, func(detail *kafka.GroupDetail, err error) {
		if seq != gd.detailSeq || gd.SelectedGroup.Peek() != group {
			return // stale response
		}
		gd.DetailLoading.Set(false)
		if err != nil {
			gd.Detail.Set(nil)
			gd.DetailErr.Set(kafka.FriendlyError(err))
			return
		}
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

// ResetGroupOffsets resets the selected group's offsets and reloads details.
func (s *AppState) ResetGroupOffsets(c *ui.Context, req kafka.ResetRequest) {
	p, ok := s.ActiveProfile()
	if !ok {
		return
	}
	gd := s.Groups()
	if gd.Resetting.Peek() {
		return
	}
	gd.Resetting.Set(true)
	gd.ResetResult.Set(nil)
	RunAsync(c, 35*time.Second, func(ctx context.Context) ([]kafka.ResetPartitionResult, error) {
		return kafka.ResetGroupOffsets(ctx, p, req)
	}, func(results []kafka.ResetPartitionResult, err error) {
		gd.Resetting.Set(false)
		if err != nil {
			c.AddToast(ui.Toast{Title: "修改 Offset 失败", Description: kafka.FriendlyError(err), Type: "error"})
			return
		}
		gd.ResetResult.Set(results)
		failed := 0
		for _, r := range results {
			if r.Error != "" {
				failed++
			}
		}
		if failed > 0 {
			c.AddToast(ui.Toast{Title: fmt.Sprintf("Offset 修改部分失败（%d/%d）", failed, len(results)), Type: "error"})
		} else {
			c.AddToast(ui.Toast{Title: fmt.Sprintf("已修改 %d 个分区的 Offset", len(results))})
		}
		// Reloading the list also reloads the selected group's detail.
		s.LoadGroups(c)
	})
}
