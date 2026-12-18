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
