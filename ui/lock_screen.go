package uiapp

import (
	s "github.com/egoist/mygo/style"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/state"
)

// lockScreen replaces the whole workspace while the app is locked. It only
// offers password entry and unlocking; no connection data or controls are
// rendered. A draggable strip at the top keeps the borderless window movable.
func lockScreen(st *state.AppState) {
	c := ui.Current()
	password := ui.NewSignal("")
	errMsg := ui.NewSignal("")
	attempt := func() {
		if st.UnlockApp(c, password.Peek()) {
			return
		}
		errMsg.Set(tr("密码错误，请重试"))
		password.Set("")
	}

	ui.Column().Style(
		s.Width(s.Fill), s.Height(s.Fill), s.Direction(s.Vertical),
		s.Background(s.Palette.Background),
	).Children(func() {
		ui.Row().DragWindow().Style(s.Width(s.Fill), s.Height(windowTitleBarHeight), s.NoShrink(true)).Children(func() {})
		ui.Box().Style(s.Grow(1), s.MinHeight(0), s.Align(s.Center), s.Justify(s.Center), s.Padding(space4)).Children(func() {
			ui.Column().Style(
				s.Width(400), s.MaxWidth(440), s.Gap(space3), s.Padding(28),
				s.Radius(radiusLg), s.Background(s.Palette.Surface),
				s.BorderWidth(1), s.BorderColor(s.Palette.Border),
			).Children(func() {
				ui.Column().Style(s.Gap(space1), s.Align(s.Center), s.Width(s.Fill)).Children(func() {
					ui.Icon(iconLock).Style(s.Width(34), s.Height(34), s.TextColor(s.Palette.Accent))
					ui.Text(tr("应用已锁定")).Style(s.FontSize(fs(18)), s.FontWeight(s.Bold))
					ui.Text(tr("所有连接已断开。输入应用锁密码以继续使用。")).Style(hintStyle)
				})
				ui.Column().Style(s.Gap(space1), s.Width(s.Fill)).Children(func() {
					ui.Text(tr("应用锁密码")).Style(fieldLabelStyle)
					ui.TextInput(password).Password(true).AutoFocus().Placeholder(tr("输入应用锁密码")).
						Label(tr("应用锁密码")).Style(s.Width(s.Fill)).OnKey(func(k ui.KeyEvent) bool {
						if k.Key == ui.KeyEnter {
							attempt()
							return true
						}
						return false
					})
				})
				ui.Show(func() bool { return errMsg.Get() != "" }, func() {
					ui.Text(func() string { return errMsg.Get() }).Style(s.FontSize(fs(12)), s.TextColor(s.Palette.Danger))
				})
				ui.PrimaryButton(tr("解锁")).Style(s.Width(s.Fill)).OnClick(attempt)
				ui.Text("KafkaDuo v"+st.CurrentVersion()).Style(tiny, muted, s.Width(s.Fill), s.Align(s.Center))
			})
		})
	})
}
