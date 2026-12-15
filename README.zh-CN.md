# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` 为 Go 客户端和服务端实现了 QUIC v1。请求和应答可以通过同一条双向流可靠传输。对于玩家位置这类只需保留最新值的数据，可以在同一连接上用 DATAGRAM 发送。

在 Linux 上，`Service` 让多个连接共用一个 UDP 套接字。一个 goroutine 运行 [urex](https://pkg.go.dev/code.hybscloud.com/urex) 事件循环，负责 TLS 1.3 握手、数据包收发、超时处理和回调。阻塞任一回调都会拖慢该循环上的所有连接。

## 安装

```sh
go get code.hybscloud.com/zqic
```

请使用 Go 1.27 或更高版本。Linux 服务要求内核版本为 6.18 或更高，并启用 io_uring，支持 amd64、arm64、riscv64 和 loong64。默认的 arm64 构建要求 CPU 支持 FEAT_LSE2。请为默认的 io_uring 实例预留 64 MiB 可锁定内存。

## 在 urex 上接入一个客户端

这个服务端在 `127.0.0.1:4433` 上接受一个连接，打印协商出的应用层协议后退出。将以下两段代码依次放入 `func serve(ctx context.Context, cert tls.Certificate) error` 的函数体。请传入 ECDSA 或 Ed25519 证书及其私钥。

只需注册一次 `svc.Middleware()`。用 [sock](https://pkg.go.dev/code.hybscloud.com/sock) 绑定 UDP 套接字，再将其文件描述符传给 `BindFD`。调用成功后，服务接管套接字，并在停机时将其关闭。所有服务方法（包括 `Wake`）都应在运行事件循环的 goroutine 上调用。

```go
runCtx, fail := context.WithCancelCause(ctx)
defer fail(nil)

svc, err := zqic.NewService(zqic.ServiceConfig{
	EndpointConfig: zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 8},
	OnError:        func(_ zqic.ConnRef, err error) { fail(err) },
})
if err != nil {
	return err
}
handler := urex.Apply(urex.NoopHandler{}, svc.Middleware())
rt, err := urex.NewRuntime(handler, urex.DefaultRuntimeOptions())
if err != nil {
	return err
}
defer rt.Shutdown()

socket, err := sock.NewNetUDPSocket(false)
if err != nil {
	return err
}
if err := socket.Bind(sock.NewSockaddrInet4([4]byte{127, 0, 0, 1}, 4433)); err != nil {
	_ = socket.Close()
	return err
}
if err := svc.BindFD(socket.FD().Raw()); err != nil {
	_ = socket.Close()
	return err
}
```

启动事件循环前先准备好 TLS 握手。`Accept` 成功时会预留一个连接名额，并将 `opening` 交给服务管理。若调用失败，调用方可以重试或关闭 `opening`。`rt.Run` 负责推进握手。

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS: &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"example/1"},
	},
	OnEstablished: func(ref zqic.ConnRef, state zqic.PeerState) {
		protocol = state.NegotiatedProtocol
		rt.Stop()
	},
})
if err != nil {
	return err
}
if _, err := svc.Accept(opening); err != nil {
	_ = opening.Close()
	return err
}
if err := rt.Run(runCtx); err != nil {
	if err == runCtx.Err() {
		return context.Cause(runCtx)
	}
	return errors.Join(err, context.Cause(runCtx))
}
fmt.Println(protocol)
return nil
```

在客户端配置服务端名称和可信根证书池，并将 `example/1` 加入 ALPN 列表。握手成功后，服务端打印 `example/1`。如果客户端只提供 `different/1`，`OnError` 会取消事件循环，`serve` 随即返回 TLS 错误。

本例调用 `rt.Stop()` 请求停止整个运行时。回调返回后，`rt.Run` 推进停机流程。要同时服务多个客户端，请保持事件循环运行，每次调用 `Accept` 前都用 `PrepareOpening` 准备一次新的握手。等待接入的请求和活动连接共用 `Capacity` 指定的名额。

在 `OnError` 中，根据 `ConnRef` 单独处理握手失败的连接，让其他客户端保持连接。零值表示 UDP 服务发生了不可恢复的错误。正常停机时，服务会为每个尚未完成的连接请求报告 `urex.ErrClosed`，并附上对应的引用。[关闭连接或服务](transport.md#closing-a-connection-or-the-service)

客户端使用 `ClientRole` 和 `Dial` 建立连接。要接管已通过认证的连接，请使用 `Adopt`。[客户端与服务端配置](transport.md#running-on-urex)

## 遇到背压时写入应答

要发送应答，请将 `OnEstablished` 中的 `rt.Stop()` 替换为 `flight, ok := ref.Flight()`。如果 `ok` 为 `true`，用下面的函数 `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)` 打开一条单向流。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

应答由四字节的大端长度字段和紧随其后的 `"ok"` 组成。在事件循环中创建 `msg := &reply{allowed: true}`，将 `openReply` 返回的写入句柄 `w` 传给 `msg.send(svc, w)`。每次尝试写入前，服务都会调用 `grant` 检查是否仍允许发送。

```go
type reply struct {
	allowed            bool
	accepted           int
	writeErr, closeErr error
}

func (r *reply) send(svc *zqic.Service, w zqic.StreamWriter) error {
	data := []byte{0, 0, 0, 2, 'o', 'k'}
	grant := func(zqic.StreamWriter) bool { return r.allowed }
	done := func(n int, err error) {
		r.accepted, r.writeErr = n, err
		if err == nil || err == zqic.ErrAppendDenied {
			r.closeErr = w.CloseWrite()
		}
	}
	return svc.Append(w, data, grant, done)
}
```

如果 `Append` 返回 `nil`，说明服务已将请求加入队列。请保持 `data` 不变，直到 `done` 被调用。将 `OpeningConfig.StreamSendBufferSize` 设为 `4` 时，头部恰好填满发送缓冲区。

| 写入头部后 | 完成回调 | 本地已接纳的数据 |
| --- | --- | --- |
| 收到 ACK 后缓冲区腾出空间，仍允许发送应答。 | `done(6, nil)` | 头部和 `"ok"` |
| 消息体等待写入期间，事件循环将 `msg.allowed` 设为 `false` 并调用 `svc.Wake()`。 | `done(4, zqic.ErrAppendDenied)` | 仅头部 |

`done` 中的 `n` 表示本地已接纳的字节数。回调报告成功时，对端可能还没收到消息体。

本例中，`w.CloseWrite()` 将流的最终偏移量设为 `n`。即使撤销了发送权限，对端仍可能收到头部。请用新流发送下一条应答，以免对端把它当成上一条未完成消息的后续内容。

重试范围取决于哪个调用返回了 `iox.ErrWouldBlock`。

- `Append` 因写入句柄正忙或队列已满而拒绝了请求，后续也不会为该请求调用 `done`。等有空位时，在同一个 `w` 上重试整个请求。
- 如果直接调用 `w.Write(data)` 时已接纳 `n` 个字节，请在 `OnWritable` 中仅重试 `data[n:]`。

[检查权限的写入](transport.md#guarded-stream-writes) · [用 iox 恢复写入](transport.md#resuming-a-write-with-iox)

## 读取带长度前缀的消息

QUIC 在每条流内按顺序交付字节，消息边界由应用定义。在 `OpeningConfig.OnReadable` 中，将读取句柄传给 `func readLength(r zqic.StreamReader) (uint32, error)`。即使头部分布在 `Peek` 返回的两个切片中，函数成功时也只会消费四个字节。

```go
if err := r.Readable(4); err != nil {
	return 0, err
}
first, second, err := r.Peek()
if err != nil {
	return 0, err
}
var header [4]byte
n := copy(header[:], first)
copy(header[n:], second)
return binary.BigEndian.Uint32(header[:]), r.Consume(4)
```

如果 `Readable(4)` 返回 `iox.ErrWouldBlock`，请将控制权交还事件循环。头部收齐或流结束时，在 `OnReadable` 中重试。等待不会增加接收额度。流和连接都必须有足够的额度接收这四个字节。

为每条流记录消息体的剩余字节数（本例初始值为 `2`）。消息体可能已经到达，请立即调用 `Peek`。从借用的只读切片中只解码或复制属于当前消息的字节，再调用 `Consume(n)` 释放已处理的字节。

继续读取，直到流结束或遇到 `iox.ErrWouldBlock`。如果因阻塞而未读完消息体，请保存剩余字节数，下次触发 `OnReadable` 时继续读取消息体。

如果尚未收齐头部或消息体就收到 `io.EOF`，请消费剩余字节并丢弃这条消息。上例中只收到头部的应答就属于这种情况。[读取流](transport.md#receive-grants-and-stream-retirement)

## 限制并发流数

### 本端发起的流

`OpenUniStream` 返回 `zqic.ErrStreamLimit` 时，调用 [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream)。返回 `nil` 时立即重试。返回 `iox.ErrWouldBlock` 时，等对端提高上限后在 `wake` 中重试。等待期间不会预留流 ID。

### 对端发起的流

要一次只接收一条单向流，请用 `p := zqic.DefaultTransportParams()` 初始化参数。将 `InitialMaxStreamsUni` 保持为零，并将 `InitialMaxStreamDataUni` 和 `InitialMaxData` 都设为至少四个字节，以便接收头部。将 `&p` 传给 `OpeningConfig.Params`。

在 `OnEstablished` 中调用 [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams)。收到 FIN 后若仍未消费最后一个字节，下一条流就需要等待。缩小窗口不会收回已授予的额度。

## 发送 DATAGRAM

每个 QUIC DATAGRAM 承载一条消息。DATAGRAM 丢失后，QUIC 不会重传。

- 要接收 DATAGRAM，请在 `OpeningConfig.Params` 中将 `MaxDatagramFrameSize` 设为正值。指定 `Params` 会替换建立连接时使用的默认参数，请一并设置流数和字节数上限。
- 发送前调用 `limit, ok := flight.MaxDatagramPayload()`。当 `ok` 为 `true` 且 `len(data) <= limit` 时，调用 `flight.QueueDatagram(data)`。入队成功时数据已复制，可以立即复用缓冲区。

[DATAGRAM 大小限制与入队结果](transport.md#unreliable-datagrams)

## 运行示例和测试

在仓库根目录依次运行以下命令。

1. 运行[套接字示例](example_linux_test.go)和写入权限测试。`TestServiceFramedAppend` 验证对端在第一条流上只收到头部，在下一条流上收到完整应答。
2. 在 IPv4 和 IPv6 上验证[双向 TLS 认证、流和 DATAGRAM](service_opening_linux_test.go)。
3. 检查套接字空闲或接收方保留最后一个字节时的[流数额度](service_linux_test.go)。
4. 检查停机和提交队列容量受限时的行为。在 `TestServiceRuntimeStopAfterAppend` 中，写入端接纳了四个字节，完成回调随即停止运行时。对端一个字节也没收到。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[验证](agents/verification.md) · [基准测试](agents/verification.md#hosted-benchmarks) · [数据包保护](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
