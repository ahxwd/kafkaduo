// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build windows

package storage

import (
	"errors"
	"fmt"
	"syscall"
	"unsafe"
)

var (
	crypt32DLL             = syscall.NewLazyDLL("crypt32.dll")
	kernel32DLL            = syscall.NewLazyDLL("kernel32.dll")
	procCryptProtectData   = crypt32DLL.NewProc("CryptProtectData")
	procCryptUnprotectData = crypt32DLL.NewProc("CryptUnprotectData")
	procLocalFree          = kernel32DLL.NewProc("LocalFree")
)

const cryptProtectUIForbidden = 0x1

type dataBlob struct {
	cbData uint32
	pbData *byte
}

func newDataBlob(data []byte) dataBlob {
	if len(data) == 0 {
		return dataBlob{}
	}
	return dataBlob{cbData: uint32(len(data)), pbData: &data[0]}
}

func copyAndFreeBlob(blob dataBlob) []byte {
	if blob.cbData == 0 || blob.pbData == nil {
		return nil
	}
	out := make([]byte, blob.cbData)
	copy(out, unsafe.Slice(blob.pbData, blob.cbData))
	_, _, _ = procLocalFree.Call(uintptr(unsafe.Pointer(blob.pbData)))
	return out
}

// protectCredentials encrypts credentials.json bytes with Windows DPAPI
// (CryptProtectData), bound to the current user account, so other local
// users cannot read stored SASL passwords even though Go's chmod only maps
// the read-only bit on Windows.
func protectCredentials(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}
	in := newDataBlob(data)
	var out dataBlob
	desc, err := syscall.UTF16PtrFromString("KafkaDuo credentials")
	if err != nil {
		return nil, err
	}
	r1, _, callErr := procCryptProtectData.Call(
		uintptr(unsafe.Pointer(&in)),
		uintptr(unsafe.Pointer(desc)),
		0, 0, 0,
		cryptProtectUIForbidden,
		uintptr(unsafe.Pointer(&out)),
	)
	if r1 == 0 {
		if callErr == nil || callErr == syscall.Errno(0) {
			callErr = errors.New("CryptProtectData failed")
		}
		return nil, fmt.Errorf("DPAPI 加密凭证失败：%w", callErr)
	}
	return copyAndFreeBlob(out), nil
}

// unprotectCredentials decrypts a DPAPI-protected credentials.json. A
// legacy plaintext JSON file (starting with '{') is returned unchanged so
// upgrades keep working.
func unprotectCredentials(data []byte) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}
	trimmed := data
	for len(trimmed) > 0 && (trimmed[0] == ' ' || trimmed[0] == '\n' || trimmed[0] == '\r' || trimmed[0] == '\t') {
		trimmed = trimmed[1:]
	}
	if len(trimmed) > 0 && trimmed[0] == '{' {
		return data, nil
	}
	in := newDataBlob(data)
	var out dataBlob
	r1, _, callErr := procCryptUnprotectData.Call(
		uintptr(unsafe.Pointer(&in)),
		0, 0, 0, 0,
		cryptProtectUIForbidden,
		uintptr(unsafe.Pointer(&out)),
	)
	if r1 == 0 {
		if callErr == nil || callErr == syscall.Errno(0) {
			callErr = errors.New("CryptUnprotectData failed")
		}
		return nil, fmt.Errorf("DPAPI 解密凭证失败：%w", callErr)
	}
	return copyAndFreeBlob(out), nil
}
