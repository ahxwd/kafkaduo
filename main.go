package main

import (
	"log"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/i18n"
	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
	uiapp "mygo-kafkatool/ui"
	"mygo-kafkatool/update"
)

func main() {
	// Tune the Go runtime before any large buffers are allocated (see
	// state.ApplyMemoryTuning).
	state.ApplyMemoryTuning()
	store, err := storage.DefaultStore()
	if err != nil {
		log.Fatalf("初始化配置目录失败：%v", err)
	}
	st := state.New(store)

	// Restore appearance, language and update channel before the window opens.
	prefs := st.Prefs.Peek()
	i18n.Set(prefs.EffectiveLanguage())
	// Pin the native appearance (title bar, window buttons, menus) to the
	// saved theme's light/dark family; Root installs the window palette.
	mygo.Theme.SetSource(uiapp.ThemeSourceFor(prefs.Theme))
	mygo.Updater.SetPrereleases(prefs.EffectiveUpdateChannel() == update.ChannelPrerelease)

	mygo.App.WhenReady(func() {
		mygo.NewWindow(mygo.WindowOptions{
			Title:          "KafkaDuo",
			Width:          1380,
			Height:         880,
			MinWidth:       1040,
			MinHeight:      680,
			TitleBarStyle:  mygo.TitleBarHidden,
			TitleBarHeight: 38,
			Opacity:        prefs.EffectiveWindowOpacity(),
			// Remember where the user left the window.
			StateKey: "main",
			Content:  ui.View(func() { uiapp.Root(st) }),
		})
	})
	if err := mygo.App.Run(); err != nil {
		log.Fatal(err)
	}
}
