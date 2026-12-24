// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

const maxHTTPRedirects = 5

// sameOriginRedirectPolicy refuses cross-origin redirects so credentials
// attached to a request (for example ksqlDB HTTP Basic auth) are never
// forwarded to a different host or downgraded from HTTPS to HTTP.
func sameOriginRedirectPolicy(req *http.Request, via []*http.Request) error {
	if len(via) >= maxHTTPRedirects {
		return errors.New("重定向次数过多")
	}
	if len(via) == 0 {
		return nil
	}
	orig := via[0].URL
	if !strings.EqualFold(req.URL.Scheme, orig.Scheme) || !strings.EqualFold(req.URL.Host, orig.Host) {
		return fmt.Errorf("拒绝跨源重定向：%s → %s", orig.Redacted(), req.URL.Redacted())
	}
	return nil
}

// safeHTTPRedirectPolicy allows http/https redirects but blocks protocol
// downgrades (HTTPS → HTTP) and non-HTTP schemes.
func safeHTTPRedirectPolicy(req *http.Request, via []*http.Request) error {
	if len(via) >= maxHTTPRedirects {
		return errors.New("重定向次数过多")
	}
	scheme := strings.ToLower(req.URL.Scheme)
	if scheme != "http" && scheme != "https" {
		return fmt.Errorf("拒绝重定向到不支持的协议 %q", req.URL.Scheme)
	}
	if len(via) > 0 && strings.EqualFold(via[0].URL.Scheme, "https") && scheme != "https" {
		return errors.New("拒绝从 HTTPS 降级到 HTTP 的重定向")
	}
	return nil
}
