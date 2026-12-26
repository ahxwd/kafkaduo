// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package uiapp

import (
	"bytes"
	_ "embed"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/jpeg"
	"image/png"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"mygo-kafkatool/storage"
)

// baseIconPNG is the bundled 512x512 application icon (a compact indexed
// PNG shared with MyGo's packaged app icon). The dark, light and mono
// variants shown in settings are derived from it at runtime; users can also
// pick their own image, stored as custom_icon.png in the config dir.
//
//go:embed assets/icon.png
var baseIconPNG []byte

const (
	// appIconCustom is the preference value for a user-supplied app icon.
	appIconCustom       = "custom"
	customIconFileName  = "custom_icon.png"
	customIconSize      = 512
	maxCustomIconInput  = 16 << 20
	maxCustomIconSource = 8192
)

var (
	iconVariantMu   sync.Mutex
	iconVariants    = map[string][]byte{}
	lastApplied     string
	lockIconMu      sync.Mutex
	lockIconBitmaps = map[string]*ui.Bitmap{}
)

// firstIconDir returns the explicit config directory when one was passed by
// the caller, keeping the helpers easy to test with temporary stores.
func firstIconDir(dirs []string) string {
	if len(dirs) > 0 {
		return strings.TrimSpace(dirs[0])
	}
	return ""
}

// customIconPath resolves the path of the persisted custom icon. An empty dir
// falls back to the active default configuration directory.
func customIconPath(dir string) string {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		if s, err := storage.DefaultStore(); err == nil {
			dir = s.Dir
		}
	}
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, customIconFileName)
}

// hasCustomIcon reports whether a usable custom icon file exists in dir.
func hasCustomIcon(dir string) bool {
	path := customIconPath(dir)
	if path == "" {
		return false
	}
	info, err := os.Stat(path)
	return err == nil && !info.IsDir() && info.Size() > 0
}

// squareIcon center-crops src to a square and scales it to size×size with
// bilinear interpolation. Transparent pixels are interpolated premultiplied
// so edges do not pick up dark fringes.
func squareIcon(src image.Image, size int) *image.NRGBA {
	b := src.Bounds()
	w, h := b.Dx(), b.Dy()
	side := w
	if h < side {
		side = h
	}
	offX := b.Min.X + (w-side)/2
	offY := b.Min.Y + (h-side)/2
	dst := image.NewNRGBA(image.Rect(0, 0, size, size))
	sample := func(x, y int) (r, g, bl, a float64) {
		c := color.NRGBAModel.Convert(src.At(offX+x, offY+y)).(color.NRGBA)
		af := float64(c.A) / 255
		return float64(c.R) * af, float64(c.G) * af, float64(c.B) * af, float64(c.A)
	}
	for y := 0; y < size; y++ {
		sy := (float64(y)+0.5)*float64(side)/float64(size) - 0.5
		y0 := int(math.Floor(sy))
		fy := sy - float64(y0)
		if y0 < 0 {
			y0, fy = 0, 0
		}
		y1 := y0 + 1
		if y1 >= side {
			y1 = side - 1
		}
		for x := 0; x < size; x++ {
			sx := (float64(x)+0.5)*float64(side)/float64(size) - 0.5
			x0 := int(math.Floor(sx))
			fx := sx - float64(x0)
			if x0 < 0 {
				x0, fx = 0, 0
			}
			x1 := x0 + 1
			if x1 >= side {
				x1 = side - 1
			}
			r00, g00, b00, a00 := sample(x0, y0)
			r10, g10, b10, a10 := sample(x1, y0)
			r01, g01, b01, a01 := sample(x0, y1)
			r11, g11, b11, a11 := sample(x1, y1)
			w00 := (1 - fx) * (1 - fy)
			w10 := fx * (1 - fy)
			w01 := (1 - fx) * fy
			w11 := fx * fy
			a := a00*w00 + a10*w10 + a01*w01 + a11*w11
			r := r00*w00 + r10*w10 + r01*w01 + r11*w11
			g := g00*w00 + g10*w10 + g01*w01 + g11*w11
			bl := b00*w00 + b10*w10 + b01*w01 + b11*w11
			if a > 0.5 {
				r, g, bl = r/(a/255), g/(a/255), bl/(a/255)
			}
			dst.SetNRGBA(x, y, color.NRGBA{
				R: clampByte(r), G: clampByte(g), B: clampByte(bl), A: clampByte(a),
			})
		}
	}
	return dst
}

// saveCustomIcon validates a user-picked PNG or JPEG image, center-crops it to
// a square 512×512 PNG and writes it atomically into the config directory.
func saveCustomIcon(dir string, data []byte) error {
	if len(data) == 0 {
		return errors.New(tr("自定义图标文件为空"))
	}
	if len(data) > maxCustomIconInput {
		return errors.New(tr("自定义图标文件过大（最大 16 MB）"))
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf(tr("无法解析图片：%v"), err)
	}
	if format != "png" && format != "jpeg" {
		return errors.New(tr("仅支持 PNG 或 JPEG 图片"))
	}
	if cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width > maxCustomIconSource || cfg.Height > maxCustomIconSource {
		return errors.New(tr("图片尺寸过大（最大 8192×8192）"))
	}
	src, _, err := image.Decode(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf(tr("无法解析图片：%v"), err)
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, squareIcon(src, customIconSize)); err != nil {
		return err
	}
	target := customIconPath(dir)
	if target == "" {
		return errors.New(tr("无法写入自定义图标"))
	}
	root := filepath.Dir(target)
	if err := os.MkdirAll(root, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(root, ".custom-icon-*.png")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(buf.Bytes()); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, target); err != nil {
		os.Remove(tmpName)
		return err
	}
	// Forget cached bitmaps and applied state so the new image shows up right
	// away even though the variant key stays "custom".
	lockIconMu.Lock()
	lockIconBitmaps = map[string]*ui.Bitmap{}
	lockIconMu.Unlock()
	iconVariantMu.Lock()
	lastApplied = ""
	iconVariantMu.Unlock()
	return nil
}

// appIconBitmap returns a small decoded icon for in-app surfaces such as the
// lock screen and the settings preview. It caches per image identity so a
// replaced custom icon is picked up on the next render.
func appIconBitmap(variant string, dirs ...string) *ui.Bitmap {
	if variant == "" {
		variant = "default"
	}
	key := variant
	if variant == appIconCustom {
		if info, err := os.Stat(customIconPath(firstIconDir(dirs))); err == nil {
			key = fmt.Sprintf("custom:%d:%d", info.ModTime().UnixNano(), info.Size())
		}
	}
	lockIconMu.Lock()
	if b, ok := lockIconBitmaps[key]; ok {
		lockIconMu.Unlock()
		return b
	}
	lockIconMu.Unlock()
	data, err := appIconPNG(variant, dirs...)
	if err != nil {
		return nil
	}
	b, err := ui.DecodeBitmapScaled(data, 192)
	if err != nil {
		return nil
	}
	lockIconMu.Lock()
	lockIconBitmaps[key] = b
	lockIconMu.Unlock()
	return b
}

// appIconPNG returns the PNG data of an icon variant ("default", "dark",
// "light", "mono" or "custom"). Custom icons are read from the config dir.
func appIconPNG(variant string, dirs ...string) ([]byte, error) {
	if variant == "" || variant == "default" {
		return baseIconPNG, nil
	}
	if variant == appIconCustom {
		path := customIconPath(firstIconDir(dirs))
		if path == "" {
			return nil, errors.New(tr("未设置自定义图标"))
		}
		data, err := readFileLimited(path, maxCustomIconInput)
		if err != nil {
			return nil, err
		}
		if _, err := png.DecodeConfig(bytes.NewReader(data)); err != nil {
			return nil, err
		}
		return data, nil
	}
	iconVariantMu.Lock()
	defer iconVariantMu.Unlock()
	if data, ok := iconVariants[variant]; ok {
		return data, nil
	}
	src, err := png.Decode(bytes.NewReader(baseIconPNG))
	if err != nil {
		return nil, err
	}
	bounds := src.Bounds()
	dst := image.NewNRGBA(bounds)
	for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
		for x := bounds.Min.X; x < bounds.Max.X; x++ {
			c := color.NRGBAModel.Convert(src.At(x, y)).(color.NRGBA)
			r, g, b := float64(c.R), float64(c.G), float64(c.B)
			switch variant {
			case "dark":
				r, g, b = r*0.68+8, g*0.72+12, b*0.80+22
			case "light":
				r, g, b = r*0.55+255*0.45, g*0.58+255*0.42, b*0.62+255*0.38
			case "mono":
				l := 0.299*r + 0.587*g + 0.114*b
				r, g, b = l*0.92, l*0.92, l*0.92
			}
			dst.SetNRGBA(x, y, color.NRGBA{
				R: clampByte(r), G: clampByte(g), B: clampByte(b), A: c.A,
			})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, dst); err != nil {
		return nil, err
	}
	iconVariants[variant] = buf.Bytes()
	return iconVariants[variant], nil
}

func clampByte(v float64) uint8 {
	switch {
	case v < 0:
		return 0
	case v > 255:
		return 255
	default:
		return uint8(v + 0.5)
	}
}

// iconApplyKey identifies what to push to the OS. For custom icons the file
// mtime and size are included so re-picking an image reapplies it even though
// the preference value stays "custom".
func iconApplyKey(variant string, dirs ...string) string {
	if variant != appIconCustom {
		return variant
	}
	info, err := os.Stat(customIconPath(firstIconDir(dirs)))
	if err != nil {
		return variant
	}
	return fmt.Sprintf("custom:%d:%d", info.ModTime().UnixNano(), info.Size())
}

// applyAppIcon pushes the selected icon variant to the Dock (macOS) and the
// window / taskbar (Windows, Linux). It is a no-op in headless tests and
// before the native app is ready. A missing custom icon falls back to default.
func applyAppIcon(variant string, dirs ...string) {
	if variant == "" {
		variant = "default"
	}
	if variant == appIconCustom && !hasCustomIcon(firstIconDir(dirs)) {
		variant = "default"
	}
	key := iconApplyKey(variant, dirs...)
	iconVariantMu.Lock()
	if lastApplied == key {
		iconVariantMu.Unlock()
		return
	}
	iconVariantMu.Unlock()
	if runtime.GOOS != "darwin" && runtime.GOOS != "windows" && runtime.GOOS != "linux" {
		return
	}
	data, err := appIconPNG(variant, dirs...)
	if err != nil {
		return
	}
	if !mygo.App.IsReady() {
		return
	}
	if runtime.GOOS == "darwin" {
		_ = mygo.App.Dock.SetIcon(data)
	}
	if w := mygo.CurrentWindow(); w != nil {
		_ = w.SetIcon(data)
	}
	iconVariantMu.Lock()
	lastApplied = key
	iconVariantMu.Unlock()
}
