package uiapp

import (
	"bytes"
	_ "embed"
	"image"
	"image/color"
	"image/png"
	"runtime"
	"sync"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"
)

// baseIconPNG is the bundled 1024x1024 application icon. The dark, light and
// mono variants shown in settings are derived from it at runtime.
//
//go:embed assets/icon.png
var baseIconPNG []byte

var (
	iconVariantMu  sync.Mutex
	iconVariants   = map[string][]byte{}
	lastApplied    string
	lockIconOnce   sync.Once
	lockIconBitmap *ui.Bitmap
)

// appIconBitmap returns a small decoded copy of the bundled app icon for
// in-app surfaces such as the lock screen. It is nil when decoding fails.
func appIconBitmap() *ui.Bitmap {
	lockIconOnce.Do(func() {
		if b, err := ui.DecodeBitmapScaled(baseIconPNG, 192); err == nil {
			lockIconBitmap = b
		}
	})
	return lockIconBitmap
}

// appIconPNG returns the PNG data of an icon variant ("default", "dark",
// "light" or "mono").
func appIconPNG(variant string) ([]byte, error) {
	if variant == "" || variant == "default" {
		return baseIconPNG, nil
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

// applyAppIcon pushes the selected icon variant to the Dock (macOS) and the
// window / taskbar (Windows, Linux). It is a no-op in headless tests and
// before the native app is ready.
func applyAppIcon(variant string) {
	if variant == "" {
		variant = "default"
	}
	iconVariantMu.Lock()
	if lastApplied == variant {
		iconVariantMu.Unlock()
		return
	}
	iconVariantMu.Unlock()
	if runtime.GOOS != "darwin" && runtime.GOOS != "windows" && runtime.GOOS != "linux" {
		return
	}
	data, err := appIconPNG(variant)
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
	lastApplied = variant
	iconVariantMu.Unlock()
}
