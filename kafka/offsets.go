// Copyright (C) 2026 KafkaDuo Authors
// SPDX-License-Identifier: AGPL-3.0-or-later
//
// This file is part of KafkaDuo, licensed under the GNU Affero General
// Public License v3.0 (or any later version). See LICENSE for details.

package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// listOffsetsCompat lists partition offsets for the given topics (all topics
// when none are given) at timestamp: -2 = earliest, -1 = latest, or epoch
// milliseconds.
//
// It replaces kadm.ListStartOffsets / ListEndOffsets / ListOffsetsAfterMilli
// because those assume the ListOffsets v1+ response shape: they leave
// MaxNumOffsets at 0 and read only the v1+ Offset field. A Kafka 0.10.0 broker
// (ListOffsets max version 0) expects MaxNumOffsets=1 and replies with the old
// OldStyleOffsets array, so kadm reports every partition's offset as -1 with no
// error. This helper sends the request itself and understands both response
// shapes.
func listOffsetsCompat(ctx context.Context, cl *kgo.Client, timestamp int64, topics ...string) (kadm.ListedOffsets, error) {
	adm := kadm.NewClient(cl)
	tds, err := adm.ListTopicsWithInternal(ctx, topics...)
	if err != nil {
		return nil, err
	}
	list := make(kadm.ListedOffsets)
	req := kmsg.NewPtrListOffsetsRequest()
	req.ReplicaID = -1
	for _, td := range tds {
		if td.Err != nil {
			list[td.Topic] = map[int32]kadm.ListedOffset{
				-1: {Topic: td.Topic, Partition: -1, Err: td.Err},
			}
			continue
		}
		rt := kmsg.NewListOffsetsRequestTopic()
		rt.Topic = td.Topic
		for _, pd := range td.Partitions.Sorted() {
			rp := kmsg.NewListOffsetsRequestTopicPartition()
			rp.Partition = pd.Partition
			rp.Timestamp = timestamp
			rp.MaxNumOffsets = 1 // v0 only; ignored by newer brokers
			rt.Partitions = append(rt.Partitions, rp)
		}
		if len(rt.Partitions) > 0 {
			req.Topics = append(req.Topics, rt)
		}
	}
	if len(req.Topics) == 0 {
		return list, nil
	}
	shards := cl.RequestSharded(ctx, req)
	var firstErr error
	for _, sh := range shards {
		if sh.Err != nil {
			if firstErr == nil {
				firstErr = sh.Err
			}
			continue
		}
		resp, ok := sh.Resp.(*kmsg.ListOffsetsResponse)
		if !ok || resp == nil {
			if firstErr == nil {
				firstErr = errors.New("Broker 返回了无法识别的 ListOffsets 响应")
			}
			continue
		}
		mergeListOffsetsResponse(list, resp)
	}
	if firstErr != nil {
		return list, fmt.Errorf("ListOffsets 失败：%w", firstErr)
	}
	return list, nil
}

// repairGroupLagOffsets fixes the start/end offsets (and the resulting lag)
// of consumer group lag results on brokers that answer ListOffsets with v0.
//
// kadm's Lag calls ListStartOffsets/ListEndOffsets internally; on Kafka 0.10.0
// those come back with Offset = -1 for every partition (the real values sit in
// the v0 OldStyleOffsets array). The UI then shows "Log End 0" and lag 0. When
// such unset end offsets are detected we re-list start/end offsets through
// listOffsetsCompat and recompute each partition's lag with the same rules
// kadm uses: end - commit for committed partitions, end - start otherwise.
func repairGroupLagOffsets(ctx context.Context, cl *kgo.Client, lags kadm.DescribedGroupLags) {
	if !groupLagsNeedOffsetRepair(lags) {
		return
	}
	seen := map[string]struct{}{}
	for _, l := range lags {
		for t := range l.Lag {
			seen[t] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return
	}
	topics := make([]string, 0, len(seen))
	for t := range seen {
		topics = append(topics, t)
	}
	starts, startErr := listOffsetsCompat(ctx, cl, -2, topics...)
	if startErr != nil {
		debugf("groups", "repairGroupLagOffsets start offsets error: %v", startErr)
	}
	ends, endErr := listOffsetsCompat(ctx, cl, -1, topics...)
	if endErr != nil {
		debugf("groups", "repairGroupLagOffsets end offsets error: %v", endErr)
	}
	applyCompatOffsetsToGroupLags(lags, starts, ends)
}

// groupLagsNeedOffsetRepair reports whether any partition has an end offset
// that kadm left unset (-1 with no error), which only happens when the broker
// replied with the legacy v0 ListOffsets shape.
func groupLagsNeedOffsetRepair(lags kadm.DescribedGroupLags) bool {
	for _, l := range lags {
		for _, parts := range l.Lag {
			for _, ml := range parts {
				if ml.Err == nil && ml.End.Err == nil && ml.End.Offset < 0 {
					return true
				}
			}
		}
	}
	return false
}

// applyCompatOffsetsToGroupLags overlays compatible ListOffsets results onto
// group lags and recomputes each partition's lag.
func applyCompatOffsetsToGroupLags(lags kadm.DescribedGroupLags, starts, ends kadm.ListedOffsets) {
	for _, l := range lags {
		for t, parts := range l.Lag {
			tstart := starts[t]
			tend := ends[t]
			for p, ml := range parts {
				if e, ok := tend[p]; ok {
					ml.End = e
					if ml.Err == nil {
						ml.Err = e.Err
					}
				}
				if s, ok := tstart[p]; ok {
					ml.Start = s
				}
				if ml.Err == nil && ml.End.Err == nil {
					lag := ml.End.Offset
					if ml.Start.Err == nil && ml.Start.Offset >= 0 {
						lag = ml.End.Offset - ml.Start.Offset
					}
					if ml.Commit.At >= 0 {
						lag = ml.End.Offset - ml.Commit.At
					}
					if lag < 0 {
						lag = 0
					}
					ml.Lag = lag
				} else if ml.Err != nil {
					ml.Lag = -1
				}
				parts[p] = ml
			}
		}
	}
}

// mergeListOffsetsResponse folds one ListOffsets response shard into list,
// handling both the v1+ Offset field and the v0 OldStyleOffsets array.
func mergeListOffsetsResponse(list kadm.ListedOffsets, resp *kmsg.ListOffsetsResponse) {
	for _, t := range resp.Topics {
		lt := list[t.Topic]
		if lt == nil {
			lt = make(map[int32]kadm.ListedOffset)
			list[t.Topic] = lt
		}
		for _, p := range t.Partitions {
			off := p.Offset
			if resp.Version == 0 {
				// v0 has no Offset field: the requested offsets come
				// back in OldStyleOffsets (the v0 Offset stays -1).
				off = -1
				if len(p.OldStyleOffsets) > 0 {
					off = p.OldStyleOffsets[0]
				}
			}
			lt[p.Partition] = kadm.ListedOffset{
				Topic:       t.Topic,
				Partition:   p.Partition,
				Timestamp:   p.Timestamp,
				Offset:      off,
				LeaderEpoch: p.LeaderEpoch,
				Err:         kerr.ErrorForCode(p.ErrorCode),
			}
		}
	}
}
