package kafka

import (
	"context"
	"crypto/tls"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// extraOptionKeys maps librdkafka-style property names that KafkaDuo knows
// how to translate into franz-go client options.
var extraOptionKeys = map[string]string{
	// Keys managed by the form layer rather than by extraPropertyOpts; they
	// are listed here so they are not reported as unmapped.
	"security.protocol": "由表单安全协议接管",
	"sasl.mechanism":    "由表单认证机制接管",
	"sasl.username":     "由表单用户名接管",
	"sasl.password":     "由表单密码接管",
	"sasl.jaas.config":  "由 JAAS 配置解析接管",

	"request.timeout.ms":                 "请求超时开销",
	"metadata.max.age.ms":                "元数据最大缓存时间",
	"metadata.min.age.ms":                "元数据最小刷新间隔",
	"fetch.max.bytes":                    "单次拉取最大字节数",
	"max.partition.fetch.bytes":          "单分区拉取最大字节数",
	"fetch.wait.max.ms":                  "拉取最长等待",
	"fetch.min.bytes":                    "拉取最小字节数",
	"socket.timeout.ms":                  "连接/读写超时",
	"socket.connection.setup.timeout.ms": "连接建立超时",
	"retry.backoff.ms":                   "重试退避",
	"reconnect.backoff.ms":               "重连退避（近似映射为重试退避）",
	"message.max.bytes":                  "生产批次最大字节数",
	"batch.size":                         "生产批次最大字节数",
	"max.request.size":                   "生产批次最大字节数",
	"compression.type":                   "生产压缩算法",
	"acks":                               "生产确认级别",
	"linger.ms":                          "生产批次等待",
	"delivery.timeout.ms":                "生产投递超时",
}

// ResolvedTarget is what a profile resolves to before the Kafka client is built.
type ResolvedTarget struct {
	Bootstrap []string
	Discovery *ZKDiscovery // non-nil only for ZooKeeper mode
	Effective EffectiveConfig
}

// ResolveTarget resolves bootstrap.servers for the profile, going through
// ZooKeeper when the profile's discovery mode is "zookeeper".
func ResolveTarget(ctx context.Context, p ClusterProfile) (*ResolvedTarget, error) {
	p.Normalize()
	eff := p.Effective("")
	target := &ResolvedTarget{Effective: eff}
	switch p.DiscoveryMode {
	case DiscoveryZooKeeper:
		disc, err := ResolveFromZK(ctx, p)
		if disc != nil {
			target.Discovery = disc
		}
		if err != nil {
			return target, err
		}
		target.Bootstrap = disc.Resolved
	case DiscoveryBootstrap, "":
		hosts, err := ParseHostPorts(p.BootstrapServers)
		if err != nil {
			return target, fmt.Errorf("bootstrap.servers 无效：%w", err)
		}
		target.Bootstrap = hosts
	default:
		return target, fmt.Errorf("未知的发现方式 %q", p.DiscoveryMode)
	}
	return target, nil
}

// BuildClient constructs a franz-go client for the profile. The caller owns
// the client and must Close it. Extra options are appended after the
// profile's own (for example a manual partitioner when producing).
func BuildClient(ctx context.Context, p ClusterProfile, extra ...kgo.Opt) (*kgo.Client, *ResolvedTarget, error) {
	target, err := ResolveTarget(ctx, p)
	if err != nil {
		return nil, target, err
	}
	opts, err := clientOpts(p, target)
	if err != nil {
		return nil, target, err
	}
	opts = append(opts, extra...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, target, fmt.Errorf("创建 Kafka 客户端失败：%w", err)
	}
	return cl, target, nil
}

// clientOpts turns a profile plus its resolved target into franz-go options.
func clientOpts(p ClusterProfile, target *ResolvedTarget) ([]kgo.Opt, error) {
	eff := target.Effective
	opts := []kgo.Opt{
		kgo.SeedBrokers(target.Bootstrap...),
		kgo.ClientID(eff.ClientID),
	}
	// Baseline timeouts mirroring the effective preview defaults.
	opts = append(opts, kgo.RequestTimeoutOverhead(30*time.Second), kgo.MetadataMaxAge(5*time.Minute))

	if p.UsesSASL() {
		mech, user, pass, err := p.EffectiveSASL()
		if err != nil {
			return nil, err
		}
		scramAuth := scram.Auth{User: user, Pass: pass}
		switch strings.ToUpper(strings.TrimSpace(mech)) {
		case SASLScramSHA256:
			opts = append(opts, kgo.SASL(scramAuth.AsSha256Mechanism()))
		case SASLScramSHA512:
			opts = append(opts, kgo.SASL(scramAuth.AsSha512Mechanism()))
		default:
			opts = append(opts, kgo.SASL(plain.Auth{
				User: user,
				Pass: pass,
			}.AsMechanism()))
		}
	}
	if p.UsesTLS() {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: p.TLSInsecureSkipVerify, //nolint:gosec // explicit user opt-in for self-signed clusters
		}))
	}
	extraOpts, err := extraPropertyOpts(p.ExtraProperties)
	if err != nil {
		return nil, err
	}
	opts = append(opts, extraOpts...)
	return opts, nil
}

// extraPropertyOpts translates enabled ExtraProperties into franz-go options.
// Unknown keys are ignored here (they still show up in Effective().Unmapped).
func extraPropertyOpts(items []ExtraPropItem) ([]kgo.Opt, error) {
	var opts []kgo.Opt
	for _, item := range items {
		if !item.Enabled {
			continue
		}
		key := strings.ToLower(strings.TrimSpace(item.Key))
		val := strings.TrimSpace(item.Value)
		if key == "" || key == "client.id" {
			continue
		}
		ms := func() (time.Duration, error) {
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < 0 {
				return 0, fmt.Errorf("扩展属性 %s 需要非负整数毫秒值，收到 %q", item.Key, item.Value)
			}
			return time.Duration(n) * time.Millisecond, nil
		}
		i32 := func() (int32, error) {
			n, err := strconv.ParseInt(val, 10, 64)
			if err != nil || n < 0 || n > int64(^uint32(0)>>1) {
				return 0, fmt.Errorf("扩展属性 %s 需要非负整数，收到 %q", item.Key, item.Value)
			}
			return int32(n), nil
		}
		switch key {
		case "request.timeout.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.RequestTimeoutOverhead(d))
		case "metadata.max.age.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.MetadataMaxAge(d))
		case "metadata.min.age.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.MetadataMinAge(d))
		case "fetch.max.bytes":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMaxBytes(n))
		case "max.partition.fetch.bytes":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMaxPartitionBytes(n))
		case "fetch.wait.max.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMaxWait(d))
		case "fetch.min.bytes":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.FetchMinBytes(n))
		case "socket.timeout.ms", "socket.connection.setup.timeout.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.DialTimeout(d))
		case "retry.backoff.ms", "reconnect.backoff.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			backoff := d
			opts = append(opts, kgo.RetryBackoffFn(func(int) time.Duration { return backoff }))
		case "message.max.bytes", "batch.size", "max.request.size":
			n, err := i32()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.ProducerBatchMaxBytes(n))
		case "compression.type":
			switch strings.ToLower(val) {
			case "none":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
			case "gzip":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.GzipCompression()))
			case "snappy":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.SnappyCompression()))
			case "lz4":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.Lz4Compression()))
			case "zstd":
				opts = append(opts, kgo.ProducerBatchCompression(kgo.ZstdCompression()))
			default:
				return nil, fmt.Errorf("扩展属性 compression.type 不支持 %q（可选 none/gzip/snappy/lz4/zstd）", item.Value)
			}
		case "acks":
			switch strings.ToLower(val) {
			case "0":
				opts = append(opts, kgo.RequiredAcks(kgo.NoAck()), kgo.DisableIdempotentWrite())
			case "1":
				opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
			case "-1", "all":
				opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
			default:
				return nil, fmt.Errorf("扩展属性 acks 不支持 %q（可选 0/1/all）", item.Value)
			}
		case "linger.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.ProducerLinger(d))
		case "delivery.timeout.ms":
			d, err := ms()
			if err != nil {
				return nil, err
			}
			opts = append(opts, kgo.RecordDeliveryTimeout(d))
		}
	}
	return opts, nil
}

// withTimeout derives a context with a deadline when the parent has none or
// a longer one.
func withTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(ctx)
	}
	if existing, ok := ctx.Deadline(); ok && time.Until(existing) <= d {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, d)
}
