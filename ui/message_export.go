// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"fmt"
	"strings"
	"sync"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/kafka"
	"mygo-kafkatool/state"
)

// saveExportDialog is a package variable so tests can replace the native
// save dialog with a temporary path while exercising the export pipeline.
// The mutex keeps test overrides race-free with background export goroutines.
var (
	saveExportDialogMu sync.RWMutex
	saveExportDialog   = func(opts mygo.SaveDialogOptions) (string, error) {
		return mygo.Dialog.Save(opts)
	}
)

func saveExportDialogPath(opts mygo.SaveDialogOptions) (string, error) {
	saveExportDialogMu.RLock()
	fn := saveExportDialog
	saveExportDialogMu.RUnlock()
	return fn(opts)
}

// selectedMessageRecords returns the selected records in display order, and
// ignores selection keys that belong to messages hidden by a filter or no
// longer present in the refreshed list.
func selectedMessageRecords(visible []kafka.MessageRecord, selected *ui.Set[string]) []kafka.MessageRecord {
	if selected == nil || selected.PeekLen() == 0 {
		return nil
	}
	out := make([]kafka.MessageRecord, 0, min(len(visible), selected.PeekLen()))
	for _, m := range visible {
		if selected.PeekHas(state.MessageKey(m)) {
			out = append(out, m)
		}
	}
	return out
}

// saveSelectedMessages exports the selected records' values (one per line, no
// metadata envelope) after the user chooses a destination. A private copy
// keeps a running live-tail buffer from mutating while the save dialog is open.
func saveSelectedMessages(c *ui.Context, topic string, d *state.TopicData, msgs []kafka.MessageRecord, format string) {
	if len(msgs) == 0 {
		c.Toast(tr("请先选择要导出的消息"))
		return
	}
	exportMsgs := append([]kafka.MessageRecord(nil), msgs...)
	mode := decodeModes[clampInt(d.DecodeMode.Peek(), 0, len(decodeModes)-1)]
	ext := format
	if ext == "txt" || ext == "text" {
		ext = "txt"
	}
	defaultName := fmt.Sprintf("%s-selected-messages.%s", sanitizeFilename(topic), ext)
	go func() {
		path, derr := saveExportDialogPath(mygo.SaveDialogOptions{
			Title:       tr("保存选中消息"),
			DefaultPath: defaultName,
			Filters: []mygo.FileFilter{
				{Name: strings.ToUpper(ext), Extensions: []string{ext}},
				{Name: tr("所有文件"), Extensions: []string{"*"}},
			},
		})
		if derr != nil || path == "" {
			return
		}
		werr := writeMessagesFile(path, exportMsgs, format, mode)
		released := int64(0)
		for i := range exportMsgs {
			released += int64(len(exportMsgs[i].Key) + len(exportMsgs[i].Value))
		}
		c.Post(func() {
			state.MaybeScheduleMemoryTrim(released)
			if werr != nil {
				c.AddToast(ui.Toast{Title: tr("保存失败"), Description: werr.Error(), Type: "error"})
				return
			}
			c.Toast(fmt.Sprintf(tr("已导出 %d 条消息到 %s"), len(exportMsgs), path))
		})
	}()
}

func saveSingleMessageField(c *ui.Context, topic string, d *state.TopicData, m kafka.MessageRecord, field string) {
	mode := decodeModes[clampInt(d.DecodeMode.Peek(), 0, len(decodeModes)-1)]
	base := fmt.Sprintf("%s-p%d-o%d", sanitizeFilename(topic), m.Partition, m.Offset)
	var defaultName, content string
	switch field {
	case "key":
		defaultName = base + "-key.txt"
		content = kafka.DecodeBytes(m.Key, kafka.DecodeText)
	default:
		defaultName = base + "-value" + detailSaveExt(mode)
		content = kafka.DecodeBytes(m.Value, mode)
	}
	saveTextFile(c, tr("保存单条消息"), defaultName, content)
}
