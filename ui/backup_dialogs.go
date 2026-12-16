package uiapp

import (
	"fmt"
	"os"
	"strings"

	"github.com/egoist/mygo"
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/state"
	"mygo-kafkatool/storage"
)

func formatBackupSize(n int64) string {
	switch {
	case n < 1024:
		return fmt.Sprintf("%d B", n)
	case n < 1024*1024:
		return fmt.Sprintf("%.1f KB", float64(n)/1024)
	default:
		return fmt.Sprintf("%.1f MB", float64(n)/(1024*1024))
	}
}

func backupEncryptionLabel(encrypted bool) string {
	if encrypted {
		return "后量子加密"
	}
	return "明文"
}

// backupDialog lets the user create a JSON backup immediately (into the
// backups directory or any chosen path) and inspect recent backups.
func backupDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label("备份")
		panel.Style(s.Width(640), s.Padding(18), s.Gap(10))
		c := ui.Current()
		notice := ui.NewSignal("")
		errSig := ui.NewSignal("")
		initial := []storage.BackupFileInfo{}
		if st.Store != nil {
			if list, err := st.Store.ListBackups(); err == nil {
				initial = list
			}
		}
		backups := ui.NewSignalFunc(initial, nil)
		refresh := func() {
			if st.Store == nil {
				return
			}
			list, err := st.Store.ListBackups()
			if err != nil {
				errSig.Set(err.Error())
				return
			}
			backups.Set(list)
		}

		ui.Text("备份").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text("备份包含全部连接配置、SASL 密码、JAAS 配置、ksqlDB 凭据、偏好设置与更新 Token，保存为一个 JSON 文件。").Style(hintStyle, s.LineHeight(1.5))
		ui.Dynamic(func() {
			if strings.TrimSpace(st.BackupKey.Get()) != "" {
				ui.Text("✓ 已配置备份密钥：敏感内容使用 ML-KEM-768 + AES-256-GCM 后量子加密保存").Style(s.FontSize(12), s.TextColor(s.Palette.Success))
			} else {
				ui.Text("未配置备份密钥：备份将以明文 JSON 保存。可在 设置 → 备份与恢复 中配置后量子加密密钥。").Style(s.FontSize(12), s.TextColor(s.Palette.Warning))
			}
		})
		ui.Text(func() string {
			prefs := st.Prefs.Get()
			auto := "已开启"
			if !prefs.BackupAutoEnabled() {
				auto = "已关闭"
			}
			return fmt.Sprintf("自动备份：%s · 间隔 %d 小时 · 保留 %d 份", auto, prefs.EffectiveBackupIntervalHours(), prefs.EffectiveBackupKeep())
		}).Style(hintStyle)
		if st.Store != nil {
			kvRow("备份目录", st.Store.BackupsDir())
		}
		ui.Text("最近备份").Style(sectionTitle)
		ui.Show(func() bool { return len(backups.Get()) == 0 }, func() {
			ui.Text("还没有备份文件。点击“立即备份”创建第一份备份。").Style(hintStyle)
		})
		ui.Show(func() bool { return len(backups.Get()) > 0 }, func() {
			ui.Box().Style(s.Width(s.Fill), s.MaxHeight(160), s.BorderWidth(1), s.BorderColor(s.Palette.Border),
				s.Radius(radiusMd), s.Background(s.Palette.Background), s.Overflow(s.Clip)).Children(func() {
				ui.ScrollView().Style(s.Gap(2), s.Padding(6)).Children(func() {
					ui.For(backups, func(b storage.BackupFileInfo) string { return b.Name }, func(b storage.BackupFileInfo) {
						ui.Row().Style(s.Align(s.Center), s.Gap(space2)).Children(func() {
							ui.Text(b.Name).Style(small, s.SingleLine(true)).Tooltip(b.Path)
							if b.Encrypted {
								pill(backupEncryptionLabel(true), "success")
							} else {
								pill(backupEncryptionLabel(false), "warning")
							}
							ui.Spacer()
							ui.Text(b.ModTime.Format("2006-01-02 15:04:05")).Style(tiny, muted)
							ui.Text(formatBackupSize(b.Size)).Style(tiny, muted)
						})
					})
				})
			})
		})
		ui.Show(func() bool { return notice.Get() != "" }, func() {
			ui.Text(notice).Style(s.FontSize(12), s.TextColor(s.Palette.Success))
		})
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Align(s.Center), s.Gap(8), s.Wrap(true)).Children(func() {
			ui.PrimaryButton("立即备份").Style(smallBtn).OnClick(func() {
				path, err := st.BackupNow(c)
				if err != nil {
					errSig.Set("备份失败：" + err.Error())
					notice.Set("")
					return
				}
				errSig.Set("")
				notice.Set("已备份到 " + path)
				refresh()
				c.Toast("备份已完成")
			})
			ui.Button("另存为 JSON…").Style(smallBtn).OnClick(func() {
				data, err := st.BuildBackup()
				if err != nil {
					errSig.Set("备份失败：" + err.Error())
					notice.Set("")
					return
				}
				go func() {
					path, derr := mygo.Dialog.Save(mygo.SaveDialogOptions{
						Title:       "保存备份文件",
						DefaultPath: "kafkaduo-backup.json",
					})
					if derr != nil || path == "" {
						return
					}
					werr := os.WriteFile(path, data, 0o600)
					c.Post(func() {
						if werr != nil {
							errSig.Set("写入文件失败：" + werr.Error())
							return
						}
						errSig.Set("")
						notice.Set("已保存到 " + path)
						c.Toast("备份已保存")
					})
				}()
			})
			ui.Button("打开备份目录").Style(smallBtn).Disabled(st.Store == nil).OnClick(func() {
				if st.Store == nil {
					return
				}
				dir := st.Store.BackupsDir()
				_ = os.MkdirAll(dir, 0o700)
				if err := mygo.Shell.OpenPath(dir); err != nil {
					c.AddToast(ui.Toast{Title: "无法打开备份目录", Description: err.Error(), Type: "error"})
				}
			})
			ui.Spacer()
			ui.Button("关闭").Style(smallBtn).OnClick(func() { open.Set(false) })
		})
	})
}

// restoreDialog restores connections, credentials and preferences from a
// backup JSON document (pasted or chosen from a file).
func restoreDialog(st *state.AppState, open *ui.Signal[bool]) {
	ui.Dialog(open, func(panel ui.Element) {
		panel.Label("恢复备份")
		panel.Style(s.Width(660), s.Padding(18), s.Gap(10))
		c := ui.Current()
		text := ui.NewSignal("")
		key := ui.NewSignal("")
		errSig := ui.NewSignal("")
		meta := ui.NewSignal("")

		updateMeta := func(raw []byte) {
			bf, err := storage.BackupMetadata(raw)
			if err != nil {
				meta.Set("")
				return
			}
			enc := "明文"
			if bf.Encrypted {
				enc = "后量子加密（ML-KEM-768 + AES-256-GCM）"
			}
			meta.Set(fmt.Sprintf("创建时间：%s · %s · 格式版本 %d", bf.CreatedAt, enc, bf.Version))
		}

		doRestore := func() {
			raw := strings.TrimSpace(text.Peek())
			if raw == "" {
				errSig.Set("请粘贴备份 JSON 或从文件选择")
				return
			}
			bf, err := st.RestoreBackup(c, []byte(raw), key.Peek())
			if err != nil {
				errSig.Set(err.Error())
				return
			}
			errSig.Set("")
			open.Set(false)
			c.Toast(fmt.Sprintf("已从备份恢复（创建于 %s）", bf.CreatedAt))
		}

		ui.Text("恢复备份").Style(s.FontSize(16), s.FontWeight(s.Bold))
		ui.Text("恢复会先断开所有现有连接并关闭标签页，然后用备份中的连接、凭据与偏好设置替换当前配置。恢复后不会自动连接集群。").Style(hintStyle, s.LineHeight(1.5))
		ui.TextArea(text).Placeholder("粘贴 kafkaduo-backup.json 的内容…").Lines(6, 12).Label("备份 JSON").Style(s.Width(s.Fill))
		ui.Row().Style(s.Align(s.End), s.Gap(8), s.Wrap(true)).Children(func() {
			ui.Column().Style(s.Grow(1), s.MinWidth(260), s.Gap(space1)).Children(func() {
				ui.Text("解密密钥（加密备份需要）").Style(fieldLabelStyle)
				ui.TextInput(key).Password(true).Placeholder("留空则使用设置中配置的备份密钥").Label("备份解密密钥").Style(s.Width(s.Fill))
			})
			ui.Button("从文件选择…").Style(smallBtn).OnClick(func() {
				go func() {
					paths, err := mygo.Dialog.Open(mygo.OpenDialogOptions{
						Title:   "选择备份 JSON 文件",
						Filters: []mygo.FileFilter{{Name: "KafkaDuo 备份", Extensions: []string{"json"}}, {Name: "所有文件", Extensions: []string{"*"}}},
					})
					if err != nil || len(paths) == 0 {
						return
					}
					data, rerr := os.ReadFile(paths[0])
					c.Post(func() {
						if rerr != nil {
							errSig.Set("读取文件失败：" + rerr.Error())
							return
						}
						errSig.Set("")
						text.Set(string(data))
						updateMeta(data)
					})
				}()
			})
		})
		ui.Show(func() bool { return meta.Get() != "" }, func() {
			ui.Text(func() string { return "文件信息：" + meta.Get() }).Style(hintStyle)
		})
		ui.Text("加密备份必须填写创建备份时的同一密钥（或事先在设置中配置相同密钥）；明文备份无需密钥。").Style(hintStyle, s.LineHeight(1.5))
		errorBanner(func() string { return errSig.Get() })
		ui.Row().Style(s.Align(s.Center), s.Gap(8)).Children(func() {
			ui.Text("恢复会覆盖当前全部连接与设置").Style(tiny, muted)
			ui.Spacer()
			ui.Button("取消").Style(smallBtn).OnClick(func() { open.Set(false) })
			ui.Button("恢复并覆盖当前配置").Style(primaryDanger).OnClick(doRestore)
		})
	})
}
