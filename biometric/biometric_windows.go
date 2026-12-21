// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

//go:build windows

package biometric

import (
	"os/exec"
	"strings"
	"sync"
	"syscall"
)

// psPrelude loads the WinRT UserConsentVerifier API from Windows PowerShell
// and defines Invoke-WinRt, which waits for one IAsyncOperation and returns its
// result.
const psPrelude = `$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.Runtime.WindowsRuntime
$null = [Windows.Security.Credentials.UI.UserConsentVerifier, Windows.Security.Credentials.UI, ContentType = WindowsRuntime]
$null = [Windows.Security.Credentials.UI.UserConsentVerificationResult, Windows.Security.Credentials.UI, ContentType = WindowsRuntime]
$null = [Windows.Security.Credentials.UI.UserConsentVerifierAvailability, Windows.Security.Credentials.UI, ContentType = WindowsRuntime]
$asTask = ([System.WindowsRuntimeSystemExtensions].GetMethods() | Where-Object { $_.Name -eq 'AsTask' -and $_.GetParameters().Count -eq 1 -and $_.GetParameters()[0].ParameterType.Name.StartsWith('IAsyncOperation') -and -not $_.GetParameters()[0].ParameterType.Name.Contains('WithProgress') })[0]
function Invoke-WinRt($op, $type) {
  $task = $asTask.MakeGenericMethod($type).Invoke($null, @($op))
  $task.Wait(-1) | Out-Null
  $task.Result
}
`

var (
	availOnce sync.Once
	availKind Kind
)

// runPS runs a Windows PowerShell script without showing a console window and
// returns its trimmed output.
func runPS(script string) (string, error) {
	cmd := exec.Command("powershell.exe", "-NoProfile", "-NonInteractive", "-WindowStyle", "Hidden", "-Command", "-")
	cmd.Stdin = strings.NewReader(script)
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func available() Kind {
	availOnce.Do(func() {
		out, err := runPS(psPrelude + "Invoke-WinRt ([Windows.Security.Credentials.UI.UserConsentVerifier]::CheckAvailabilityAsync()) ([Windows.Security.Credentials.UI.UserConsentVerifierAvailability])\n")
		if err == nil && out == "Available" {
			availKind = KindWindowsHello
		}
	})
	return availKind
}

func authenticate(reason string) error {
	if available() == KindNone {
		return ErrUnsupported
	}
	quoted := strings.ReplaceAll(reason, "'", "''")
	out, err := runPS(psPrelude + "Invoke-WinRt ([Windows.Security.Credentials.UI.UserConsentVerifier]::RequestVerificationAsync('" + quoted + "')) ([Windows.Security.Credentials.UI.UserConsentVerificationResult])\n")
	if err != nil {
		return ErrFailed
	}
	switch out {
	case "Verified":
		return nil
	case "Canceled":
		return ErrCanceled
	default:
		return ErrFailed
	}
}
