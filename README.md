# CloudEvents Redis Streams Protocol for Go

基于 [CloudEvents Go SDK](https://github.com/cloudevents/sdk-go) 和 [go-redis](https://github.com/redis/go-redis) 实现的 Redis Streams 协议绑定。

提供 `Protocol`、`Sender`、`Consumer` 和 `Message`，支持 structured 与 binary 两种 CloudEvents 内容模式，并通过 Redis consumer group 实现至少一次投递。

## 功能

- 通过 `XADD` 发送 CloudEvents。
- 通过 `XREADGROUP` 和消费组接收事件，支持并发 `Receive`。
- 处理成功后通过 `XACK` 确认，失败消息保留在 Pending Entries List（PEL）。
- 可选通过 `XAUTOCLAIM` 恢复长时间未确认的消息。
- 自动创建 Stream 和消费组。
- 支持自行管理 Redis 客户端，或由协议创建并管理客户端。
- 支持 `XADD` 裁剪、阻塞读取、消费组起始 ID 等配置。

## 环境要求

- Go 1.27 或更高版本。
- Redis 5.0 或更高版本。
- 使用 `WithAutoClaimMinIdle` 时需要 Redis 6.2 或更高版本。

## 安装

```bash
go get github.com/soyacen/cloudevents_redis_streams
```

## 快速开始

### 创建协议和 CloudEvents 客户端

```go
package main

import (
	"context"
	"log"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/redis/go-redis/v9"
	redis_streams "github.com/soyacen/cloudevents_redis_streams"
)

func main() {
	p, err := redis_streams.NewProtocol(
		&redis.Options{Addr: "127.0.0.1:6379"},
		"outgoing-events", // 发送 Stream
		"incoming-events", // 接收 Stream
		"workers",         // consumer group
		"worker-1",        // consumer name
	)
	if err != nil {
		log.Fatal(err)
	}
	defer p.Close(context.Background())

	client, err := cloudevents.NewClient(p)
	if err != nil {
		log.Fatal(err)
	}

	_ = client
}
```

### 发送事件

```go
event := cloudevents.NewEvent()
event.SetID("event-123")
event.SetSource("/services/example")
event.SetType("com.example.created")
if err := event.SetData("application/json", map[string]string{
	"message": "hello",
}); err != nil {
	log.Fatal(err)
}

if result := client.Send(context.Background(), event); result != nil {
	log.Fatal(result)
}
```

事件消息默认使用 binary 编码。可以使用 binding context 强制指定编码：

```go
import "github.com/cloudevents/sdk-go/v2/binding"

result := client.Send(
	binding.WithForceStructured(context.Background()),
	event,
)
```

也可以使用 `binding.WithForceBinary` 强制使用 binary 编码。

### 接收事件

`StartReceiver` 是阻塞调用。回调成功返回后，协议会确认对应的 Stream entry。

```go
err = client.StartReceiver(context.Background(), func(
	ctx context.Context,
	received cloudevents.Event,
) error {
	log.Printf("received %s: %s", received.ID(), received.Data())
	return nil
})
if err != nil {
	log.Fatal(err)
}
```

生产环境通常使用可取消的 context，并在收到退出信号后调用 `cancel` 和 `p.Close`。

### 手动接收与确认

```go
msg, err := p.Receive(context.Background())
if err != nil {
	log.Fatal(err)
}

received, err := binding.ToEvent(context.Background(), msg)
if err != nil {
	// 保留在 PEL，等待后续恢复。
	_ = msg.Finish(cloudevents.NACK)
	log.Fatal(err)
}

log.Printf("received %s", received.ID())
if err := msg.Finish(nil); err != nil {
	log.Fatal(err)
}
```

处理失败时调用 `msg.Finish(cloudevents.NACK)`，消息会保留在 PEL 中。

## 使用已有 Redis 客户端

`FromClient` 构造函数接受 `redis.UniversalClient`，调用方负责关闭客户端：

```go
redisClient := redis.NewClient(&redis.Options{
	Addr: "127.0.0.1:6379",
})
defer redisClient.Close()

p, err := redis_streams.NewProtocolFromClient(
	redisClient,
	"outgoing-events",
	"incoming-events",
	"workers",
	"worker-1",
)
if err != nil {
	log.Fatal(err)
}
defer p.Close(context.Background())
```

也可以分别创建单向组件：

```go
sender, err := redis_streams.NewSenderFromClient(redisClient, "outgoing-events")
consumer, err := redis_streams.NewConsumerFromClient(
	redisClient,
	"incoming-events",
	"workers",
	"worker-1",
)
```

对应的所有权版本为 `NewSender`、`NewConsumer` 和 `NewProtocol`，它们接收 `*redis.Options` 并管理内部客户端。

## 配置

```go
p, err := redis_streams.NewProtocol(
	&redis.Options{Addr: "127.0.0.1:6379"},
	"outgoing-events",
	"incoming-events",
	"workers",
	"worker-1",
	redis_streams.WithSenderOptions(
		redis_streams.WithXAddArgs(redis.XAddArgs{
			MaxLen: 10_000,
			Approx: true,
		}),
	),
	redis_streams.WithConsumerOptions(
		redis_streams.WithGroupStartID("0"),
		redis_streams.WithReadBlock(5*time.Second),
		redis_streams.WithAutoClaimMinIdle(30*time.Second),
	),
)
```

| 配置 | 默认值 | 说明 |
| --- | --- | --- |
| `WithXAddArgs` | 空配置 | 配置 `XADD` 的 ID、`NOMKSTREAM`、`MAXLEN`、`MINID`、近似裁剪和 `LIMIT`；Stream 与 Values 由协议设置。 |
| `WithGroupStartID` | `"0"` | 消费组创建时使用的起始 ID；`"0"` 可读取建组前已存在的消息，`"$"` 只读取建组后的新消息。 |
| `WithReadBlock` | `5 * time.Second` | `XREADGROUP` 的阻塞时长；设为 `0` 表示持续阻塞，取消 context 或关闭 Consumer 可退出。 |
| `WithAutoClaimMinIdle` | 未启用 | 自动认领 idle 时间达到指定值的 pending 消息。 |

自动认领的 idle 时间应大于正常事件处理耗时，避免仍在处理的消息被其他消费者重复认领。

## Redis 字段映射

### Structured 模式

| 字段 | 内容 |
| --- | --- |
| `content-type` | CloudEvents 格式的媒体类型，例如 `application/cloudevents+json`。 |
| `data` | 完整的 structured CloudEvents envelope。 |

### Binary 模式

| 字段 | 内容 |
| --- | --- |
| `ce_specversion` | CloudEvents spec version。 |
| `ce_id`、`ce_source`、`ce_type` 等 | CloudEvents 标准上下文属性。 |
| `ce_<extension>` | CloudEvents 扩展属性。 |
| `content-type` | `datacontenttype`。 |
| `data` | 原始事件数据。 |

## 投递与关闭语义

- `Receive` 每次返回一条消息，可由多个 goroutine 并发调用。
- `Message.Finish(nil)` 或 ACK 会执行 `XACK`。
- NACK 或其他处理失败不会执行 `XACK`，entry 保留在 PEL 中。
- 至少一次投递可能产生重复消息，消费者应根据事件 ID 或业务键进行幂等处理。
- `Close` 会取消阻塞中的 `Receive` 和 `OpenInbound`。
- 使用 `FromClient` 构造函数时，`Close` 只停止协议自身，不关闭外部 Redis 客户端。

## 测试

运行单元测试：

```bash
go test ./...
go test -race ./...
```

集成测试通过 `REDIS_ADDR` 指定真实 Redis；未设置时会跳过。可以使用 Docker 运行完整测试：

```bash
docker run --rm -d \
  --name cloudevents-redis-streams-test \
  -p 127.0.0.1:6379:6379 \
  redis:7-alpine

REDIS_ADDR=127.0.0.1:6379 go test -race ./...

docker stop cloudevents-redis-streams-test
```

同时运行静态检查和构建：

```bash
go build ./...
go vet ./...
```
