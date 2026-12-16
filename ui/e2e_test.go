package uiapp

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/egoist/mygo/ui"
	"github.com/twmb/franz-go/pkg/kfake"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// waitFor drains posted callbacks through frames until cond holds or the
// deadline passes.
func waitFor(t *testing.T, tt *ui.Tester, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		tt.Frame()
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; texts=%q", what, tt.Texts())
}

// TestEndToEndConnectBrowseSend drives the real UI against an in-memory Kafka
// broker (kfake): connect from the sidebar, browse topics, send a message from
// the composer, fetch it back and inspect the decoded value.
func TestEndToEndConnectBrowseSend(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(2, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "e2e"
	p.Name = "E2E集群"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	// 1. Connect from the sidebar profile row.
	if err := tt.Click("连接"); err != nil {
		t.Fatalf("click connect: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})
	if !tt.HasText("已连接 · 3 Broker / 1 Topic") {
		t.Errorf("sidebar state missing; texts=%q", tt.Texts())
	}
	// The cluster overview tab opened automatically and health collection
	// fills in the health / disk cards.
	waitFor(t, tt, "cluster health", func() bool {
		return st.Health.Peek() != nil && !st.HealthLoading.Peek()
	})
	if !tt.HasText("集群概览") || !tt.HasText("Bootstrap") || !tt.HasText("Controller") {
		t.Errorf("overview not shown; texts=%q", tt.Texts())
	}
	for _, want := range []string{"集群健康", "健康评分", "Brokers", "磁盘与日志目录"} {
		if !tt.HasText(want) {
			t.Errorf("overview missing %q; texts=%q", want, tt.Texts())
		}
	}
	if h := st.Health.Peek(); h == nil || h.Brokers != 3 || h.Topics != 1 {
		t.Errorf("health = %+v", h)
	}
	// Topics loaded into the sidebar.
	if !tt.HasText("orders") || !tt.HasText("2 分区") {
		t.Errorf("topic row missing; texts=%q", tt.Texts())
	}

	// 2. Open the topic tab: it auto-fetches latest messages (none yet).
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "initial fetch", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		if !ok || tab.Kind != state.TabTopic {
			return false
		}
		d := st.TopicDataFor(tab.ID, tab.Topic)
		return d.Fetched.Peek() && !d.Loading.Peek()
	})
	if !tt.HasText("分区水位") || !tt.HasText("ISR 健康状态") {
		t.Errorf("partitions view not shown; texts=%q", tt.Texts())
	}
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)
	if len(d.Partitions.Peek()) != 2 {
		t.Errorf("partitions = %+v", d.Partitions.Peek())
	}

	// 3. Send a message from the composer.
	if err := tt.Click("发送消息"); err != nil {
		t.Fatalf("open composer: %v", err)
	}
	if err := tt.Click("Value"); err != nil {
		t.Fatalf("focus value: %v", err)
	}
	tt.Type(`{"hello":"kafkaduo"}`)
	tt.Frame()
	if err := tt.Click("发送"); err != nil {
		t.Fatalf("click send: %v", err)
	}
	waitFor(t, tt, "message sent", func() bool {
		return strings.Contains(d.SendResult.Peek(), "发送成功")
	})
	if got := d.SendResult.Peek(); !strings.Contains(got, "partition=") || !strings.Contains(got, "offset=0") {
		t.Errorf("send result = %q", got)
	}

	// 4. Browse back and fetch: the produced message appears with decoded JSON.
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("back to browse: %v", err)
	}
	if err := tt.Click("拉取消息"); err != nil {
		t.Fatalf("click fetch: %v", err)
	}
	waitFor(t, tt, "message fetched", func() bool {
		return len(d.Messages.Peek()) == 1 && !d.Loading.Peek()
	})
	if !tt.HasText("已拉取 1 条消息") {
		t.Errorf("fetched count missing; texts=%q", tt.Texts())
	}
	if !tt.HasText("kafkaduo") {
		t.Errorf("decoded value missing from detail; texts=%q", tt.Texts())
	}
	// Switch the inspector to Hex and verify the hex dump of the value.
	if err := tt.Click("Hex"); err != nil {
		t.Fatalf("click hex: %v", err)
	}
	tt.Frame()
	if !tt.HasText("7b 22 68 65 6c 6c 6f") { // {"hello
		t.Errorf("hex dump missing; texts=%q", tt.Texts())
	}

	// 5. Open the consumer groups tab (kfake has no groups here).
	if err := tt.Click("消费组"); err != nil {
		t.Fatalf("open groups: %v", err)
	}
	waitFor(t, tt, "groups loaded", func() bool {
		return st.Groups().Loaded.Peek() && !st.Groups().Loading.Peek()
	})
	if !tt.HasText("消费组") || !tt.HasText("个消费组") {
		t.Errorf("groups view not shown; texts=%q", tt.Texts())
	}

	checkClean(t, tt)
}

// TestEndToEndLiveTail starts a live follow from the current end offset,
// produces a new record directly into kfake, and verifies the tail streams it
// into the browse pane while the keyword filter stays active.
func TestEndToEndLiveTail(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "tail-e2e"
	p.Name = "实时E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-tail-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("连接"); err != nil {
		t.Fatalf("click connect: %v", err)
	}
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)
	if err := tt.Click("浏览消息"); err != nil {
		t.Fatalf("browse: %v", err)
	}

	// Start the live tail from the UI and wait until it is running.
	if err := tt.Click("实时消费"); err != nil {
		t.Fatalf("start tail: %v", err)
	}
	waitFor(t, tt, "tail running", func() bool { return d.TailRunning.Peek() })
	if !tt.HasText("实时消费中") {
		t.Errorf("tail status missing; texts=%q", tt.Texts())
	}

	// Produce a new record after the tail has started; it must appear via the
	// live follow without a manual fetch.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := kafka.ProduceMessages(ctx, p, kafka.ProduceRequest{
		Topic: "orders", Partition: 0, Key: "t1", Value: `{"event":"live"}`,
	}); err != nil {
		t.Fatalf("produce live record: %v", err)
	}
	waitFor(t, tt, "live record received", func() bool {
		return len(d.Messages.Peek()) >= 1 && strings.Contains(string(d.Messages.Peek()[0].Value), "live")
	})

	// Filtering stays active while tailing.
	if err := tt.Click("消息关键字过滤"); err != nil {
		t.Fatalf("focus filter: %v", err)
	}
	tt.Type("live")
	tt.Frame()
	if !tt.HasText("匹配 1 / 1 条") {
		t.Errorf("live filter count missing; texts=%q", tt.Texts())
	}

	// Stop the tail.
	if err := tt.Click("停止"); err != nil {
		t.Fatalf("stop tail: %v", err)
	}
	waitFor(t, tt, "tail stopped", func() bool { return !d.TailRunning.Peek() })
	checkClean(t, tt)
}

// TestEndToEndTopicConfigs loads configs from kfake through the Configs
// sub-tab, edits a value and applies it after the diff confirmation.
func TestEndToEndTopicConfigs(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "cfg-e2e"
	p.Name = "配置E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-cfg-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("连接"); err != nil {
		t.Fatalf("click connect: %v", err)
	}
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected
	})
	if err := tt.Click("orders"); err != nil {
		t.Fatalf("open topic: %v", err)
	}
	waitFor(t, tt, "topic tab", func() bool {
		tab, ok := st.TabByID(st.ActiveTabID.Peek())
		return ok && tab.Kind == state.TabTopic
	})
	tab, _ := st.TabByID(st.ActiveTabID.Peek())
	d := st.TopicDataFor(tab.ID, tab.Topic)

	if err := tt.Click("配置"); err != nil {
		t.Fatalf("open configs: %v", err)
	}
	waitFor(t, tt, "topic configs loaded", func() bool {
		return d.ConfigLoaded.Peek() && len(d.Configs.Peek()) > 0 && !d.ConfigLoading.Peek()
	})
	if !tt.HasText("retention.ms") {
		t.Errorf("configs not visible; texts=%q", tt.Texts())
	}

	if err := tt.Click("编辑配置 retention.ms"); err != nil {
		t.Fatalf("edit retention.ms: %v", err)
	}
	if err := tt.Focus("配置值 retention.ms"); err != nil {
		t.Fatalf("focus retention value: %v", err)
	}
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Type("123456")
	tt.Frame()
	if err := tt.Click("保存配置变更"); err != nil {
		t.Fatalf("save configs: %v", err)
	}
	tt.Frame()
	if !tt.HasText("设置新值") || !tt.HasText("123456") {
		t.Fatalf("diff dialog missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("确认保存"); err != nil {
		t.Fatalf("confirm save: %v", err)
	}
	waitFor(t, tt, "config applied", func() bool {
		for _, cfg := range d.Configs.Peek() {
			if cfg.Name == "retention.ms" {
				return cfg.IsCustom && cfg.Value == "123456" && !d.ConfigSaving.Peek()
			}
		}
		return false
	})
	if !tt.HasText("已保存 1 项配置变更") {
		t.Errorf("config result missing; texts=%q", tt.Texts())
	}
	checkClean(t, tt)
}

// TestEndToEndReconnectAndDisconnect drives the reconnect/disconnect buttons
// from the sidebar against a live kfake cluster.
func TestEndToEndReconnectAndDisconnect(t *testing.T) {
	cluster := kfake.MustCluster(kfake.SeedTopics(1, "orders"))
	defer cluster.Close()

	p := kafka.NewProfile()
	p.ID = "reconn-e2e"
	p.Name = "重连E2E"
	p.BootstrapServers = strings.Join(cluster.ListenAddrs(), ",")
	p.ClientID = "kafkaduo-reconn-e2e"

	st := newTestState(t, p)
	tt := ui.NewTester(func() { Root(st) }, 1380, 880)
	t.Cleanup(tt.Close)

	if err := tt.Click("连接"); err != nil {
		t.Fatalf("click connect: %v", err)
	}
	waitFor(t, tt, "connection established", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})

	// Reconnect keeps the session and reports it in a toast.
	if err := tt.Click("重连"); err != nil {
		t.Fatalf("click reconnect: %v", err)
	}
	waitFor(t, tt, "reconnect toast", func() bool {
		return tt.HasText("已重新连接 " + p.Name)
	})
	if st.ConnStateOf(p.ID).Status != state.StatusConnected {
		t.Fatalf("status after reconnect = %q", st.ConnStateOf(p.ID).Status)
	}

	// Disconnect clears brokers/topics and leaves the profile saved.
	if err := tt.Click("断开"); err != nil {
		t.Fatalf("click disconnect: %v", err)
	}
	waitFor(t, tt, "disconnect", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusIdle && len(st.Topics.Peek()) == 0 && st.Health.Peek() == nil
	})
	if !tt.HasText("已断开 " + p.Name) {
		t.Errorf("disconnect toast missing; texts=%q", tt.Texts())
	}
	if len(st.Profiles.Peek()) != 1 {
		t.Errorf("profile was removed by disconnect: %+v", st.Profiles.Peek())
	}

	// The same profile can be connected again.
	if err := tt.Click("连接"); err != nil {
		t.Fatalf("click reconnect from idle: %v", err)
	}
	waitFor(t, tt, "reconnect from idle", func() bool {
		return st.ConnStateOf(p.ID).Status == state.StatusConnected && len(st.Topics.Peek()) == 1
	})
	checkClean(t, tt)
}
