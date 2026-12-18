package uiapp

import (
	"testing"

	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/kafka"
)

func TestSettingsLanguageSwitch(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(func() {
		i18n.Set(i18n.LanguageChinese)
		tt.Close()
	})

	// Update check defaults to off and the UI starts in Chinese.
	if st.Prefs.Peek().AutoCheckEnabled() {
		t.Fatal("startup update check should default to off")
	}
	if got := st.Prefs.Peek().EffectiveLanguage(); got != i18n.LanguageChinese {
		t.Fatalf("default language = %q, want %q", got, i18n.LanguageChinese)
	}

	if err := tt.Click("打开设置"); err != nil {
		t.Fatalf("open settings: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("在线更新"); err != nil {
		t.Fatalf("open updates category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("启动时自动检查更新（正式构建生效）") {
		t.Errorf("update check switch missing; texts=%q", tt.Texts())
	}
	// Back to appearance to switch the interface language.
	if err := tt.Click("外观"); err != nil {
		t.Fatalf("open appearance category: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	// Switch the interface to English and save.
	if err := tt.Click("界面语言"); err != nil {
		t.Fatalf("open language select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("English"); err != nil {
		t.Fatalf("choose English: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("保存设置"); err != nil {
		t.Fatalf("save settings: %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "english ui", func() bool {
		return tt.HasText("New Connection") && tt.HasText("Open settings")
	})
	if got := st.Prefs.Peek().EffectiveLanguage(); got != i18n.LanguageEnglish {
		t.Fatalf("saved language = %q, want English", got)
	}
	if got := st.Prefs.Peek().Language; got != i18n.LanguageEnglish {
		t.Fatalf("persisted language = %q, want English", got)
	}

	// Switch back to Chinese.
	if err := tt.Click("Open settings"); err != nil {
		t.Fatalf("open settings (en): %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Online updates"); err != nil {
		t.Fatalf("open updates category (en): %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("Check for updates on startup (packaged builds)") {
		t.Errorf("english update check label missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("Appearance"); err != nil {
		t.Fatalf("open appearance category (en): %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("Interface language"); err != nil {
		t.Fatalf("open language select (en): %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("中文"); err != nil {
		t.Fatalf("choose Chinese: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("Save settings"); err != nil {
		t.Fatalf("save settings (en): %v (texts=%q)", err, tt.Texts())
	}
	waitFor(t, tt, "chinese ui", func() bool {
		return tt.HasText("新建连接") && tt.HasText("打开设置")
	})
	checkClean(t, tt)
}

func TestConnectionDialogKafkaVersionAndDualDiscovery(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("new connection: %v (texts=%q)", err, tt.Texts())
	}
	// Select a non-default Kafka version.
	if err := tt.Click("Kafka 集群版本"); err != nil {
		t.Fatalf("open kafka version select: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("2.4"); err != nil {
		t.Fatalf("choose kafka version 2.4: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	// Configure direct bootstrap and ZooKeeper discovery together.
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("双发现集群")
	if err := tt.Click("bootstrap.servers"); err != nil {
		t.Fatalf("focus bootstrap: %v", err)
	}
	tt.Type("127.0.0.1:9092")
	if err := tt.Click("ZooKeeper 发现"); err != nil {
		t.Fatalf("enable zookeeper discovery: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if err := tt.Click("ZooKeeper hosts"); err != nil {
		t.Fatalf("focus zk hosts: %v (texts=%q)", err, tt.Texts())
	}
	tt.Type("127.0.0.1:2181")
	tt.Frame()
	if !tt.HasText("规范化 chroot：/（根路径）→ 读取 /brokers/ids/*") {
		t.Errorf("chroot preview missing; texts=%q", tt.Texts())
	}
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save connection: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()

	profiles := st.Profiles.Peek()
	if len(profiles) != 1 {
		t.Fatalf("expected 1 saved profile, got %d", len(profiles))
	}
	got := profiles[0]
	if got.KafkaVersion != "2.4" {
		t.Errorf("KafkaVersion = %q, want 2.4", got.KafkaVersion)
	}
	if !got.ZKDiscoveryEnabled || got.DiscoveryMode != kafka.DiscoveryZooKeeper {
		t.Errorf("discovery fields = enabled %v mode %q", got.ZKDiscoveryEnabled, got.DiscoveryMode)
	}
	if got.BootstrapServers != "127.0.0.1:9092" || got.ZKHosts != "127.0.0.1:2181" {
		t.Errorf("targets = bootstrap %q zk %q", got.BootstrapServers, got.ZKHosts)
	}
	if !got.UsesBootstrap() || !got.UsesZKDiscovery() {
		t.Errorf("saved profile should keep both discovery paths: %+v", got)
	}
	// Persisted through storage.
	loaded, err := st.Store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(loaded.Profiles) != 1 || loaded.Profiles[0].KafkaVersion != "2.4" || !loaded.Profiles[0].ZKDiscoveryEnabled {
		t.Errorf("persisted profile = %+v", loaded.Profiles)
	}
	checkClean(t, tt)
}

func TestConnectionDialogIgnoresBackdropClickAndEscape(t *testing.T) {
	st := newTestState(t)
	tt := ui.NewTester(func() { Root(st) }, 1280, 820)
	t.Cleanup(tt.Close)

	if err := tt.Click("新建连接"); err != nil {
		t.Fatalf("new connection: %v (texts=%q)", err, tt.Texts())
	}
	if err := tt.Click("连接名称"); err != nil {
		t.Fatalf("focus name: %v", err)
	}
	tt.Type("未保存的连接")
	tt.Frame()

	// Clicking the backdrop outside the dialog keeps the dialog and draft.
	tt.ClickAt(ui.Point{X: 60, Y: 60})
	tt.Frame()
	if !tt.HasText("基础信息") {
		t.Fatalf("dialog closed by backdrop click; texts=%q", tt.Texts())
	}

	// Pressing Escape keeps it open too.
	tt.Key(0, ui.KeyEscape)
	tt.Frame()
	if !tt.HasText("基础信息") {
		t.Fatalf("dialog dismissed by Escape; texts=%q", tt.Texts())
	}

	// The draft is intact: saving fails only because bootstrap/ZooKeeper is
	// empty, never because the typed name was lost.
	if err := tt.Click("保存连接"); err != nil {
		t.Fatalf("save invalid: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if !tt.HasText("基础信息") {
		t.Fatalf("dialog closed on invalid save; texts=%q", tt.Texts())
	}
	if tt.HasText("请填写连接名称") {
		t.Errorf("name draft lost after backdrop/Escape; texts=%q", tt.Texts())
	}
	if !tt.HasText("bootstrap.servers") {
		t.Errorf("expected bootstrap validation error; texts=%q", tt.Texts())
	}

	// The explicit 取消 action still closes the dialog without saving.
	if err := tt.Click("取消"); err != nil {
		t.Fatalf("cancel: %v (texts=%q)", err, tt.Texts())
	}
	tt.Frame()
	if tt.HasText("基础信息") {
		t.Errorf("dialog still open after cancel; texts=%q", tt.Texts())
	}
	if len(st.Profiles.Peek()) != 0 {
		t.Errorf("profiles saved on cancel: %+v", st.Profiles.Peek())
	}
	checkClean(t, tt)
}
