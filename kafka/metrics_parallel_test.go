// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestCollectMetricsScrapesBrokersConcurrently ensures per-broker scrapes run
// in parallel: the handler only succeeds once both brokers are in flight.
func TestCollectMetricsScrapesBrokersConcurrently(t *testing.T) {
	var arrived atomic.Int32
	both := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if arrived.Add(1) == 2 {
			close(both)
		}
		select {
		case <-both:
			_, _ = w.Write([]byte("up 1\n"))
		case <-time.After(1500 * time.Millisecond):
			w.WriteHeader(http.StatusGatewayTimeout)
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	brokers := []BrokerInfo{{ID: 1, Host: "broker-1"}, {ID: 2, Host: "broker-2"}}
	res, _ := collectMetrics(ctx, srv.URL+"/metrics?host={host}&broker={broker}", brokers, nil)
	if len(res.Brokers) != 2 {
		t.Fatalf("broker metrics = %+v, want 2 rows", res.Brokers)
	}
	for _, row := range res.Brokers {
		if row.Error != "" {
			t.Fatalf("broker %d scrape error = %q (scrapes were serialized)", row.Broker, row.Error)
		}
	}
}
