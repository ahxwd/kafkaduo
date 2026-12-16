package uiapp

import (
	"testing"
	"time"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

func newTestState(t *testing.T, profiles ...kafka.ClusterProfile) *state.AppState {
	t.Helper()
	store, err := storage.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	st := state.New(store)
	if len(profiles) > 0 {
		st.Profiles.Set(profiles)
		if err := store.SaveProfiles(profiles); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

// scrollAt scrolls the scroll container under the given anchor element.
func scrollAt(t *testing.T, tt *ui.Tester, anchor string, dy float32) {
	t.Helper()
	r, ok := tt.Find(anchor)
	if !ok {
		t.Fatalf("scroll anchor %q not found; texts=%q", anchor, tt.Texts())
	}
	tt.Scroll(r.Center(), 0, dy)
	tt.Frame()
}

func markConnected(st *state.AppState, id string) {
	st.ConnStates.Set(map[string]state.ConnState{
		id: {Status: state.StatusConnected, Message: "已连接", Brokers: 1, Topics: 1},
	})
}

func sampleProfile() kafka.ClusterProfile {
	p := kafka.NewProfile()
	p.ID = "conn-test"
	p.Name = "本地测试"
	p.BootstrapServers = "127.0.0.1:9092"
	p.ClientID = "kafkaduo-test"
	return p
}

func checkClean(t *testing.T, tt *ui.Tester) {
	t.Helper()
	if u := tt.Untracked(); len(u) > 0 {
		t.Errorf("signals read once outside bindings: %v", u)
	}
	if u := tt.OwnedWrites(); len(u) > 0 {
		t.Errorf("signals written while a binding ran: %v", u)
	}
	if u := tt.StaticEffects(); len(u) > 0 {
		t.Errorf("watches/effects that read no signal: %v", u)
	}
}

func TestRootEmptyState(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)
	if !tt.HasText("KafkaDuo") {
		t.Errorf("missing app title; texts=%q", tt.Texts())
	}
	if !tt.HasText("还没有连接") {
		t.Errorf("missing empty connection hint; texts=%q", tt.Texts())
	}
	if !tt.HasText("未选择连接") {
		t.Errorf("missing status bar; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectionDialogCreateAndSave(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("click new connection: %v (texts %q)", err, tt.Texts())
	}
	if !tt.HasText("基础信息") || !tt.HasText("生效配置预览（Effective Config Preview）") {
		t.Fatalf("dialog not open; texts=%q", tt.Texts())
	}
	// The default client.id and PLAINTEXT baseline appear in the preview.
	if !tt.HasText("client.id") || !tt.HasText("PLAINTEXT") {
		t.Errorf("effective preview missing baseline; texts=%q", tt.Texts())
	}

	// Fill the name.
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("生产集群A")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v", err)
	}
	tt.Type("10.0.0.1:9092,10.0.0.2:9092")
	if err := tt.Click("client.id"); err != nil {
		t.Fatalf("focus client id: %v", err)
	}
	// Clear the prefilled value by selecting all and typing a replacement.
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("kafkaduo-prod-ops-01")
	tt.Frame()

	if !tt.HasText("kafkaduo-prod-ops-01") {
		t.Errorf("client.id not reflected in preview; texts=%q", tt.Texts())
	}

	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("click save: %v", err)
	}
	tt.Frame()

	profiles := st.Profiles.Peek()
	if len(profiles) != 1 {
		t.Fatalf("expected 1 saved profile, got %d", len(profiles))
	}
	got := profiles[0]
	if got.Name != "生产集群A" || got.BootstrapServers != "10.0.0.1:9092,10.0.0.2:9092" || got.ClientID != "kafkaduo-prod-ops-01" {
		t.Errorf("saved profile = %+v", got)
	}
	// Persisted to disk.
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Profiles) != 1 || loaded.Profiles[0].ClientID != "kafkaduo-prod-ops-01" {
		t.Errorf("persisted profiles = %+v", loaded.Profiles)
	}
	// Sidebar shows the new connection.
	if !tt.HasText("生产集群A") {
		t.Errorf("sidebar missing saved profile; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectionDialogZooKeeperChrootPreviewAndPreset(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	if err := tt.Click("ZooKeeper 发现"); err != nil {
		t.Fatalf("switch to zookeeper: %v", err)
	}
	if err := tt.Click("chroot 路径"); err != nil {
		t.Fatalf("focus chroot: %v", err)
	}
	tt.Type("kafka/")
	tt.Frame()
	if !tt.HasText("规范化 chroot：/kafka → 读取 /kafka/brokers/ids/*") {
		t.Errorf("chroot normalization preview missing; texts=%q", tt.Texts())
	}

	// Insert the default preset (低延迟调试) and check its keys show up in the
	// effective preview. The button is below the fold of the dialog body.
	scrollAt(t, tt, "基础信息", 300)
	if err := tt.Click("插入预设"); err != nil {
		t.Fatalf("insert preset: %v", err)
	}
	tt.Frame()
	if !tt.HasText("fetch.wait.max.ms") || !tt.HasText("fetch.min.bytes") {
		t.Errorf("preset keys missing from effective preview; texts=%q", tt.Texts())
	}

	// SASL_SSL shows the extra fields.
	if err := tt.Click("安全协议"); err != nil {
		t.Fatalf("open security select: %v", err)
	}
	if err := tt.Click("SASL_SSL (PLAIN)"); err != nil {
		t.Fatalf("choose SASL_SSL: %v", err)
	}
	tt.Frame()
	if !tt.HasText("SASL 用户名 *") || !tt.HasText("跳过 TLS 证书校验") {
		t.Errorf("SASL_SSL fields missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestConnectionDialogValidation(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	// Saving without a name or bootstrap servers must not save anything.
	if err := tt.Click("保存连接"); err != nil {
		t.Fatal(err)
	}
	tt.Frame()
	if len(st.Profiles.Peek()) != 0 {
		t.Fatalf("invalid profile was saved: %+v", st.Profiles.Peek())
	}
	if !tt.HasText("请填写连接名称") || !tt.HasText("bootstrap.servers") {
		t.Errorf("validation problems not shown; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestTopicTabRenderingWithData(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	st.Topics.Set([]kafka.TopicSummary{{
		Name: "orders", PartitionCount: 2, ReplicationFactor: 1, MessageCount: 5,
		Partitions: []kafka.PartitionWatermark{
			{Partition: 0, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 3, Count: 3},
			{Partition: 1, Leader: 1, Replicas: []int32{1}, ISR: []int32{1}, Start: 0, End: 2, Count: 2},
		},
	}})
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Partitions.Set(st.Topics.Peek()[0].Partitions)
	msgs := []kafka.MessageRecord{
		{
			Topic: "orders", Partition: 0, Offset: 0, Timestamp: 1700000000000,
			Key: []byte("k1"), Value: []byte(`{"orderId":1,"status":"PAID"}`),
			Headers: []kafka.MessageHeader{{Key: "trace-id", Value: []byte("abc-123")}},
			KeySize: 2, ValueSize: 30, KeyPreview: "k1", ValPreview: `{"orderId":1,"status":"PAID"}`,
			PartitionStart: 0, PartitionEnd: 3,
		},
		{
			Topic: "orders", Partition: 0, Offset: 1, Timestamp: 1700000001000,
			Value: []byte("plain-text-message"), ValueSize: 18, Tombstone: true,
			ValPreview: "plain-text-message", PartitionStart: 0, PartitionEnd: 3,
		},
	}
	d.Messages.Set(msgs)
	d.Fetched.Set(true)
	d.SelectedKey.Set(state.MessageKey(msgs[0]))

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// The default sub-tab is Partitions with ISR health.
	for _, want := range []string{"orders", "分区水位", "ISR 健康状态", "健康"} {
		if !tt.HasText(want) {
			t.Errorf("partitions pane missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Switch to Messages for the inspector.
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("click messages tab: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"orders", "已拉取 2 条消息", "消息详情", "trace-id", "abc-123"} {
		if !tt.HasText(want) {
			t.Errorf("missing %q; texts=%q", want, tt.Texts())
		}
	}
	// Keyword filter matches header values and updates the count.
	if err := tt.Click("消息关键字过滤"); err != nil {
		t.Fatalf("focus message filter: %v", err)
	}
	tt.Type("abc-123")
	tt.Frame()
	if !tt.HasText("匹配 1 / 2 条") {
		t.Errorf("keyword filter count missing; texts=%q", tt.Texts())
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Frame()

	// The inspector exposes expand/collapse controls for each section.
	for _, want := range []string{"Key", "Headers", "Value", "展开全部", "收起全部"} {
		if !tt.HasText(want) {
			t.Errorf("detail section missing %q; texts=%q", want, tt.Texts())
		}
	}

	// JSON decode mode is selected in the detail: switch to Hex and check the
	// hex dump of the selected value appears.
	if err := tt.Click("Hex"); err != nil {
		t.Fatalf("click Hex: %v", err)
	}
	tt.Frame()
	if !tt.HasText("7b 22 6f 72 64 65 72") { // {"order
		t.Errorf("hex dump missing; texts=%q", tt.Texts())
	}

	// Switch to the composer.
	if err := tt.Click("发送消息"); err != nil {
		t.Fatalf("click send tab: %v", err)
	}
	tt.Frame()
	for _, want := range []string{"目标分区", "发送条数", "添加 Header"} {
		if !tt.HasText(want) {
			t.Errorf("composer missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestTopicConfigsPaneRenderingAndDiff(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "topic:" + p.ID + ":orders", Kind: state.TabTopic, Title: "orders", Topic: "orders", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	d := st.TopicDataFor(tab.ID, "orders")
	d.Configs.Set([]kafka.TopicConfig{
		{Name: "retention.ms", Value: "1000", HasValue: true, SourceLabel: "Topic", IsCustom: true},
		{Name: "cleanup.policy", Value: "delete", HasValue: true, SourceLabel: "Default", IsDefault: true},
	})
	d.ConfigInputs = map[string]*ui.Signal[string]{
		"retention.ms":   ui.NewSignal("1000"),
		"cleanup.policy": ui.NewSignal("delete"),
	}
	d.ConfigLoaded.Set(true) // avoid a background load during the test

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("配置"); err != nil {
		t.Fatalf("click configs tab: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	for _, want := range []string{"配置（Configs）", "retention.ms", "cleanup.policy", "搜索配置", "保存变更", "恢复默认 retention.ms"} {
		if !tt.HasText(want) {
			t.Errorf("config pane missing %q; texts=%q", want, tt.Texts())
		}
	}

	// Filter by name.
	if err := tt.Click("搜索配置"); err != nil {
		t.Fatalf("focus filter: %v", err)
	}
	tt.Type("cleanup")
	tt.Frame()
	if !tt.HasText("cleanup.policy") || tt.HasText("retention.ms") {
		t.Errorf("config filter failed; texts=%q", tt.Texts())
	}

	// Reset the filter, edit a value and inspect the diff dialog.
	if err := tt.Click("搜索配置"); err != nil {
		t.Fatal(err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyDelete)
	tt.Frame()
	if err := tt.Click("编辑配置 retention.ms"); err != nil {
		t.Fatalf("click edit config: %v", err)
	}
	if err := tt.Focus("配置值 retention.ms"); err != nil {
		t.Fatalf("focus config value: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("2000")
	tt.Frame()
	if err := tt.Click("保存配置变更"); err != nil {
		t.Fatalf("click save config: %v", err)
	}
	tt.Frame()
	if !tt.HasText("1000  →  2000") || !tt.HasText("设置新值") {
		t.Errorf("diff dialog missing change; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

func TestGroupsTabRendering(t *testing.T) {
	p := sampleProfile()
	st := newTestState(t, p)
	st.ActiveProfileID.Set(p.ID)
	markConnected(st, p.ID)
	tab := state.WorkspaceTab{ID: "groups:" + p.ID, Kind: state.TabGroups, Title: "消费组", ProfileID: p.ID}
	st.Tabs.Set([]state.WorkspaceTab{tab})
	st.ActiveTabID.Set(tab.ID)
	gd := st.Groups()
	gd.Loaded.Set(true)
	gd.Groups.Set([]kafka.GroupSummary{
		{Group: "order-consumers", State: "Stable", ProtocolType: "consumer", Protocol: "range", Members: 2, TotalLag: 42},
		{Group: "empty-group", State: "Empty", Members: 0, TotalLag: 0},
	})

	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	for _, want := range []string{"order-consumers", "empty-group", "Stable", "总积压 42", "在左侧选择一个消费组"} {
		if !tt.HasText(want) {
			t.Errorf("missing %q; texts=%q", want, tt.Texts())
		}
	}
	checkClean(t, tt)
}

func TestConnectionDialogTestFailure(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatal(err)
	}
	if err := tt.Click("连接名称"); err != nil {
		t.Fatal(err)
	}
	tt.Type("不可达集群")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatal(err)
	}
	tt.Type("127.0.0.1:1")
	scrollAt(t, tt, "基础信息", 3000)
	if err := tt.Click("测试连接"); err != nil {
		t.Fatalf("click test: %v", err)
	}
	// Wait for the background test (connection refused is fast) and drain
	// posted results through frames.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if tt.HasExactText("Broker 地址解析") && tt.HasExactText("Kafka Broker 握手与元数据") && !tt.HasText("测试中…") {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !tt.HasExactText("Broker 地址解析") || !tt.HasExactText("Kafka Broker 握手与元数据") {
		t.Fatalf("test steps not shown; texts=%q", tt.Texts())
	}
	if !tt.HasText("无法建立 TCP 连接") {
		t.Errorf("expected TCP preflight failure detail; texts=%q", tt.Texts())
	}
	if !tt.HasText("✗") {
		t.Errorf("expected a failed step marker; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}
