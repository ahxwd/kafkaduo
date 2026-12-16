package main

import (
	"log"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
	uiapp "mygo-kafkatool/ui"
)

func main() {
	store, err := storage.DefaultStore()
	if err != nil {
		log.Fatalf("初始化配置目录失败：%v", err)
	}
	st := state.New(store)

	mygo.App.WhenReady(func() {
		mygo.NewWindow(mygo.WindowOptions{
			Title:     "KafkaDuo",
			Width:     1380,
			Height:    880,
			MinWidth:  1040,
			MinHeight: 680,
			// Remember where the user left the window.
			StateKey: "main",
			Content:  ui.View(func() { uiapp.Root(st) }),
		})
	})
	if err := mygo.App.Run(); err != nil {
		log.Fatal(err)
	}
}
