// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kgo"
)

// SessionSetup is the outcome of opening one cluster session: the connection
// test steps, the initial broker and topic lists, and one warmed franz-go
// client that the caller owns and must Close. All the data comes from the same
// client handshake so connecting a cluster pays one TCP/TLS/SASL setup instead
// of four separate clients.
type SessionSetup struct {
	Test    *ConnectionTestResult
	Brokers []BrokerInfo
	Topics  []TopicSummary
	Client  *kgo.Client
	Target  *ResolvedTarget
}

// EstablishSession validates the profile, performs the connection handshake,
// loads brokers and topics on the resulting client and returns that client for
// reuse by the profile's isolated session pool. On failure any client created
// internally is closed before returning.
func EstablishSession(ctx context.Context, p ClusterProfile) (*SessionSetup, error) {
	probe := probeConnection(ctx, p)
	setup := &SessionSetup{Test: probe.Result}
	if probe.Result == nil || !probe.Result.OK || probe.Client == nil {
		if probe.Client != nil {
			probe.Client.Close()
		}
		if probe.Result != nil && probe.Result.Error != "" {
			return setup, errors.New(probe.Result.Error)
		}
		return setup, errors.New("连接失败")
	}
	cl := probe.Client
	setup.Brokers = brokerInfosFromMetadata(probe.Metadata, probe.Target, p)
	topics, err := ListTopicsWithClient(ctx, cl)
	if err != nil {
		cl.Close()
		return setup, err
	}
	if ctx.Err() != nil {
		cl.Close()
		return setup, ctx.Err()
	}
	setup.Topics = topics
	setup.Client = cl
	setup.Target = probe.Target
	return setup, nil
}
