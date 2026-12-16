# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` 是面向 Go 客户端和服务端的 QUIC v1 实现。在 Linux 上，服务运行在 [urex](https://pkg.go.dev/code.hybscloud.com/urex) 之上，通过 `io_uring` 收发 UDP 数据报。

这套 API 支持**局部推理**。每个发送操作都明确规定了它能接纳多少数据、调用方何时可以复用缓冲区，以及由谁负责重试。依据这些约定和双方遵循的应用层协议，开发者和 [AI 编程智能体](AGENTS.md) 可以分别实现和检查通信两端的代码。

以遥测服务为例，服务端可以通过可靠流确认订阅，在同一连接上用不保证送达的 DATAGRAM 发送实时采样数据。如果订阅在此期间到期，服务端可以停止写入应答。已经写入的字节仍可能到达客户端。

## 安装

```sh
go get code.hybscloud.com/zqic
```

请使用 Go 1.27 或更高版本。服务要求 Linux 6.18 或更高版本，并启用 `io_uring`。支持的架构包括 amd64、arm64、riscv64 和 loong64。默认的 arm64 构建要求 CPU 支持 FEAT_LSE2。请为默认的环形队列预留 64 MiB 可锁定内存。

## 在 urex 上运行服务端

一个 `Service` 可以让多个连接共用一个 UDP 套接字。运行 urex 事件循环的 goroutine 负责 TLS 1.3 握手、数据包收发、超时处理和回调执行。所有服务方法（包括 `Wake`）都应在这个 goroutine 上调用。任一回调阻塞都会拖慢该循环上的所有连接。

下面的服务端在 `127.0.0.1:4433` 上接受一个连接，打印协商出的应用层协议后退出。将以下两段代码依次放入 `func serve(ctx context.Context, cert tls.Certificate) error` 的函数体。请传入 ECDSA 或 Ed25519 证书及其私钥。

### 绑定 UDP 套接字

创建运行时时，只需注册一次 `svc.Middleware()`。用 [sock](https://pkg.go.dev/code.hybscloud.com/sock) 绑定套接字，再将其文件描述符传给 `BindFD`。调用成功后，服务接管套接字，并在停机时将其关闭。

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

### 接受连接

准备好 TLS 握手后，将 `opening` 传给 `Accept`。调用成功时，服务会预留一个连接名额并接管 `opening`。如果调用失败，可以重试或关闭它。调用 `rt.Run` 后，事件循环会推进握手。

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

客户端使用 `ClientRole` 和 `Dial` 建立连接。请配置服务端名称和可信根证书池，并将 `example/1` 加入 ALPN 列表。握手成功后，服务端打印 `example/1`。如果客户端只提供 `different/1`，`OnError` 会取消事件循环，`serve` 随即返回 TLS 错误。

要接管已通过认证的连接，请使用 `Adopt`。[客户端与服务端配置](transport.md#running-on-urex)

### 处理多个客户端的连接

本例中的 `rt.Stop()` 请求停止整个运行时。回调返回后，`rt.Run` 开始执行停机流程。要同时服务多个客户端，请保持事件循环运行，每次调用 `Accept` 前都用 `PrepareOpening` 准备一次新的握手。等待接入的请求和活动连接共用 `Capacity` 指定的名额。

在 `OnError` 中，根据 `ConnRef` 单独处理握手失败的连接。零值引用表示 UDP 服务发生了不可恢复的错误。正常停机时，服务会为每个尚未完成的连接请求报告 `urex.ErrClosed`，并附上对应的引用。[关闭连接或服务](transport.md#closing-a-connection-or-the-service)

## 遇到背压时写入应答

要在握手完成后确认已有的订阅，请将 `OnEstablished` 中的 `rt.Stop()` 替换为 `flight, ok := ref.Flight()`。如果 `ok` 为 `true`，就打开一条新的单向流。下面是 `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)` 的函数体。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

应答的前四个字节以大端序表示消息体长度，后两个字节是 `"ok"`。在事件循环中创建 `msg := &reply{allowed: true}`，将 `openReply` 返回的写入句柄 `w` 传给 `msg.send(svc, w)`。

将两个回调函数传给 `Service.Append`。每次尝试写入前，`grant` 读取 `msg.allowed`，判断订阅是否仍然有效。请求结束时，`done` 记录结果，并在写入成功或权限检查未通过时关闭流的写入端。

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

如果 `Append` 返回 `nil`，请求已经入队，后续重试由服务负责。请保持 `data` 不变，直到 `done` 被调用。如果 `Append` 返回错误，请求仍由调用方持有，服务不会为该请求调用 `done`。

### 写入受阻后如何恢复

[服务](service_write_linux.go)将每次写入尝试表示为一个 [kont](https://pkg.go.dev/code.hybscloud.com/kont) 操作。将 `OpeningConfig.StreamSendBufferSize` 设为 `4` 时，头部恰好填满缓冲区，底层写入操作返回 `(4, iox.ErrWouldBlock)`。按照 [iox](https://pkg.go.dev/code.hybscloud.com/iox) 的约定，服务先将这四个字节计入写入进度，再等待缓冲区腾出空间。

服务用 [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) 的残余状态记录累计接纳的字节数，并据此确定从哪里继续写入。即使 QUIC 重传了头部，下一次写入仍从 `data[4:]` 开始。

收到确认（ACK）后，缓冲区可能会腾出空间。是否允许继续写入 `"ok"` 由应用决定。服务在同一事件循环中用 [cove](https://pkg.go.dev/code.hybscloud.com/cove) 检查当前的 `grant` 并执行写入。

| 写入头部后发生的事件 | 完成回调 | 本地已接纳的数据 |
| --- | --- | --- |
| 收到 ACK 后缓冲区腾出空间，订阅仍然有效。 | `done(6, nil)` | 头部和 `"ok"` |
| 订阅到期。应用在事件循环中将 `msg.allowed` 设为 `false` 并调用 `svc.Wake()`。 | `done(4, zqic.ErrAppendDenied)` | 仅头部 |

要测试订阅到期时的处理规则，请在写入头部后分别尝试 `msg.allowed` 的两种取值，并在 `done` 中检查 `n` 和 `err`。`n` 表示服务在各次尝试中为这条应答累计接纳的字节数。

本例中，`w.CloseWrite()` 将流的最终偏移量设为 `n`。撤销发送权限无法收回已经写入的头部。请用新流发送下一条应答，以免对端把它当成上一条未完成消息的后续内容。

## 读取带长度前缀的消息

`done(6, nil)` 被调用时，客户端可能还没收到消息体。QUIC 保证流内的字节按顺序交付。客户端根据长度前缀判断应答是否完整。

在 `OpeningConfig.OnReadable` 中，将读取句柄传给 `func readLength(r zqic.StreamReader) (uint32, error)`。即使头部跨越 `Peek` 返回的两个切片，函数成功时也只会消费四个字节。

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

继续读取，直到流结束。如果读取返回 `iox.ErrWouldBlock`，请保存剩余字节数，在下次触发 `OnReadable` 时继续读取。

如果尚未收齐消息就收到 `io.EOF`，请消费剩余字节并丢弃这条不完整的消息。[读取流](transport.md#receive-grants-and-stream-retirement)

如果用 [sess](https://pkg.go.dev/code.hybscloud.com/sess) 描述接收方的角色，请在解码消息体期间让[接收操作](transport.md#guarded-stream-writes)保持挂起。解码完成后，将完整的值 `"ok"` 传给该操作，只恢复一次。如果流在头部之后就结束了，请丢弃该操作，并为下一条流发起新的接收操作。

### 客户端能从应答中知道什么

假设订阅恰好在写入端接纳全部六个字节之后、客户端读取应答之前到期。此时客户端读到的仍是 `"ok"`，与订阅有效时完全相同。如果需要由客户端判断订阅是否到期，应用层协议可以在应答中携带到期时间，并规定如何处理时钟偏差。

## 限制并发流数

如果每条应答都使用一条新流，何时能打开下一条流取决于对端授予的流数额度。

### 本端发起的流

`OpenUniStream` 返回 `zqic.ErrStreamLimit` 时，调用 [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream)。返回 `nil` 时立即重试。返回 `iox.ErrWouldBlock` 时，等对端提高上限后在 `wake` 中重试。等待期间不会预留流 ID。

### 对端发起的流

要一次只接收一条单向流，请用 `p := zqic.DefaultTransportParams()` 初始化参数。将 `InitialMaxStreamsUni` 保持为零，并将 `InitialMaxStreamDataUni` 和 `InitialMaxData` 都设为至少四个字节，以便接收头部。将 `&p` 传给 `OpeningConfig.Params`。

在 `OnEstablished` 中调用 [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams)。收到 FIN 后若仍未消费最后一个字节，下一条流就需要等待。缩小窗口不会收回已授予的额度。

## 发送 DATAGRAM

如果只关心最新的测量值，可以将每个采样值放在一个独立的 QUIC DATAGRAM 中发送。DATAGRAM 保留消息边界，无需打开流或添加应用层长度前缀。DATAGRAM 丢失后，QUIC 不会重传。

- 要接收 DATAGRAM，请在 `OpeningConfig.Params` 中将 `MaxDatagramFrameSize` 设为正值。指定 `Params` 会替换建立连接时使用的默认参数，请一并设置流数和字节数上限。
- 发送前调用 `limit, ok := flight.MaxDatagramPayload()`。当 `ok` 为 `true` 且 `len(data) <= limit` 时，调用 `flight.QueueDatagram(data)`。入队成功时数据已复制，可以立即复用缓冲区。

## 发送受阻时如何重试

发送操作返回 `iox.ErrWouldBlock` 时，先计入已经完成的部分。例如，`w.Write(data)` 返回 `(4, iox.ErrWouldBlock)` 时，应在 `OnWritable` 中继续写入 `data[4:]`。

| 调用 | 本地处理结果 | 下一步 |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | 已写入 `n` 个字节。 | 在已配置的 `OnWritable` 回调中只重试 `data[n:]`。 |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | 写入句柄正忙或队列已满，请求未入队。 | 有空位后，在同一个 `w` 上重试整个请求。 |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | 队列已满，未复制任何字节。 | 队列腾出空间后，重新提交完整的采样数据，或改发最新的采样值。 |

## 运行示例和测试

在仓库根目录运行以下检查。可通过 [Go 源码索引](agents/source.md) 查找各项操作的实现。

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
