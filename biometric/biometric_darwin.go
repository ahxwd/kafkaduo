// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build darwin && !ios

package biometric

import (
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
	"github.com/ebitengine/purego/objc"
)

// LocalAuthentication constants (LAContext / LAError).
const (
	policyBiometrics = 1 // LAPolicyDeviceOwnerAuthenticationWithBiometrics

	laErrorAuthenticationFailed = -1
	laErrorUserCancel           = -2
	laErrorUserFallback         = -3
	laErrorSystemCancel         = -4
	laErrorPasscodeNotSet       = -5
	laErrorBiometryNotAvailable = -6
	laErrorBiometryNotEnrolled  = -7
	laErrorBiometryLockout      = -8
	laErrorAppCancel            = -9
)

var (
	loadOnce  sync.Once
	loadErr   error
	objcSend  uintptr
	poolPush  func() uintptr
	poolPop   func(uintptr)
	availOnce sync.Once
	availKind Kind
)

// load opens Foundation and LocalAuthentication and resolves the Objective-C
// runtime entry points. Everything is driven through purego, so the app stays
// free of cgo.
func load() error {
	loadOnce.Do(func() {
		for _, path := range []string{
			"/System/Library/Frameworks/Foundation.framework/Foundation",
			"/System/Library/Frameworks/LocalAuthentication.framework/LocalAuthentication",
		} {
			if _, err := purego.Dlopen(path, purego.RTLD_GLOBAL|purego.RTLD_NOW); err != nil {
				loadErr = err
				return
			}
		}
		libobjc, err := purego.Dlopen("/usr/lib/libobjc.A.dylib", purego.RTLD_GLOBAL|purego.RTLD_NOW)
		if err != nil {
			loadErr = err
			return
		}
		objcSend, err = purego.Dlsym(libobjc, "objc_msgSend")
		if err != nil {
			loadErr = err
			return
		}
		purego.RegisterLibFunc(&poolPush, libobjc, "objc_autoreleasePoolPush")
		purego.RegisterLibFunc(&poolPop, libobjc, "objc_autoreleasePoolPop")
	})
	return loadErr
}

// send messages obj with selector and integer or pointer arguments, returning
// the result as a word. Pointers passed through uintptr are kept alive by the
// compiler until the call returns.
//
//go:uintptrescapes
func send(obj uintptr, selector string, args ...uintptr) uintptr {
	var a [8]uintptr
	a[0], a[1] = obj, uintptr(objc.RegisterName(selector))
	n := copy(a[2:], args)
	r, _, _ := purego.SyscallN(objcSend, a[:n+2]...)
	return r
}

func sendBool(obj uintptr, selector string, args ...uintptr) bool {
	return byte(send(obj, selector, args...)) != 0
}

// newContext returns a retained LAContext, or 0 when the class is missing.
func newContext() uintptr {
	cls := uintptr(objc.GetClass("LAContext"))
	if cls == 0 {
		return 0
	}
	return send(send(cls, "alloc"), "init")
}

// nsString returns an autoreleased NSString with a copy of s.
func nsString(s string) uintptr {
	cls := uintptr(objc.GetClass("NSString"))
	if cls == 0 || s == "" {
		return 0
	}
	b := unsafe.StringData(s)
	str := send(send(cls, "alloc"), "initWithBytes:length:encoding:",
		uintptr(unsafe.Pointer(b)), uintptr(len(s)), 4) // NSUTF8StringEncoding
	runtime.KeepAlive(s)
	if str == 0 {
		return 0
	}
	return send(str, "autorelease")
}

func available() Kind {
	availOnce.Do(func() {
		if err := load(); err != nil {
			return
		}
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		pool := poolPush()
		defer poolPop(pool)
		ctx := newContext()
		if ctx == 0 {
			return
		}
		var nsErr uintptr
		if sendBool(ctx, "canEvaluatePolicy:error:", policyBiometrics, uintptr(unsafe.Pointer(&nsErr))) {
			availKind = KindTouchID
		}
	})
	return availKind
}

func authenticate(reason string) error {
	if err := load(); err != nil {
		return ErrUnsupported
	}
	done := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		pool := poolPush()
		defer poolPop(pool)

		ctx := newContext()
		if ctx == 0 {
			done <- ErrUnsupported
			return
		}
		var nsErr uintptr
		if !sendBool(ctx, "canEvaluatePolicy:error:", policyBiometrics, uintptr(unsafe.Pointer(&nsErr))) {
			done <- mapNSError(nsErr)
			return
		}
		var once sync.Once
		finish := func(err error) { once.Do(func() { done <- err }) }
		block := objc.NewBlock(func(_ objc.Block, success bool, err objc.ID) {
			if success {
				finish(nil)
				return
			}
			finish(mapNSError(uintptr(err)))
		})
		text := nsString(reason)
		if text == 0 {
			finish(ErrFailed)
			return
		}
		ok := sendBool(ctx, "evaluatePolicy:localizedReason:reply:", policyBiometrics, text, uintptr(block))
		if !ok {
			finish(ErrFailed)
		}
	}()
	return <-done
}

// mapNSError maps an LAContext NSError to one of this package's errors.
func mapNSError(errID uintptr) error {
	if errID == 0 {
		return ErrFailed
	}
	code := int32(int64(send(errID, "code")))
	switch code {
	case laErrorUserCancel, laErrorUserFallback, laErrorSystemCancel, laErrorAppCancel:
		return ErrCanceled
	case laErrorBiometryNotAvailable, laErrorBiometryNotEnrolled, laErrorPasscodeNotSet:
		return ErrUnavailable
	case laErrorAuthenticationFailed, laErrorBiometryLockout:
		return ErrFailed
	default:
		return ErrFailed
	}
}
