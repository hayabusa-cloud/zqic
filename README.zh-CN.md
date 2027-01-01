# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

使用 Go 实现的 QUIC v1，在 Linux 上基于 [urex](https://pkg.go.dev/code.hybscloud.com/urex) 和 `io_uring` 运行。

## 概述

`zqic` 是面向 Go 客户端和服务端的 QUIC v1 传输协议实现。同一条连接既能承载可靠的字节流，也能传输不保证送达的 QUIC DATAGRAM。在 Linux 上，urex 事件循环负责 TLS 握手、UDP 收发和协议超时处理。

例如，遥测服务端可以通过一条流确认订阅，并将每个实时读数放在单独的 DATAGRAM 中发送。如果订阅在应答写到一半时到期，服务端可以停止写入。客户端仍可能收到写入端已经接纳的字节。

服务端根据已接纳的字节数确定写入的起始位置，并根据订阅状态判断是否允许继续写入。客户端则根据长度前缀判断应答是否完整。借助这种**局部推理**，开发者和 [AI 编程智能体](AGENTS.md) 可以按照双方约定的消息格式分别实现和测试两端，无需追踪另一端的回调执行过程。

## 安装

```sh
go get code.hybscloud.com/zqic
```

请使用 Go 1.27 或更高版本。服务要求 Linux 6.18 或更高版本，并启用 `io_uring`。支持的架构包括 amd64、arm64、riscv64 和 loong64。默认的 arm64 构建要求 CPU 支持 FEAT_LSE2。

每个环形队列默认注册 64 MiB 的缓冲区。为内核队列预留空间时，可按每个默认环形队列 80 MiB 估算 `RLIMIT_MEMLOCK`，并计入同一用户下运行的所有环形队列。请参阅 [urex 内存估算示例](https://github.com/hayabusa-cloud/urex/blob/v0.3.0/docs/performance.md#locked-memory)。

## 在 urex 上运行服务端

在仓库根目录运行以下命令，即可通过回环接口试用[客户端和服务端](service_opening_linux_test.go)。测试会自行生成证书，并与下方的服务端示例一样调用 [`PrepareOpening`](transport.md#opening-a-connection)。如果 Go 启用了 FIPS 140 模式，该调用会返回错误。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestServiceDirectOpening$' .
```

`udp4` 和 `udp6` 两项测试都应显示 `PASS`。在每项测试中，双方相互验证身份，交换 DATAGRAM，并通过一条流传输 `"ordered"`。

一个 `Service` 可以让多个连接共用一个 UDP 套接字。运行 urex 事件循环的 goroutine 负责 TLS 1.3 握手、数据包收发、超时处理和回调执行。所有服务方法（包括 `Wake`）都应在这个 goroutine 上调用。任一回调阻塞都会拖慢该循环上的所有连接。

先从只接受一个连接的服务端开始。它在 `127.0.0.1:4433` 上监听，握手成功后打印协商出的应用层协议并退出。将以下两段代码依次放入 `func serve(ctx context.Context, cert tls.Certificate) error` 的函数体。请传入 ECDSA 或 Ed25519 证书及其私钥。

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

绑定套接字后，为每个入站连接调用一次 `PrepareOpening`。`Accept` 成功时，服务会预留一个连接名额并接管 `opening`。如果 `Accept` 失败，可以用同一个 `opening` 重试，也可以将其关闭。事件循环在 `rt.Run` 运行期间推进 TLS 握手。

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

如果连接已经通过认证，可以用 [`Adopt`](transport.md#adopting-an-established-connection) 将其交给服务管理。

### 处理多个客户端的连接

本例中的 `rt.Stop()` 请求停止整个运行时。回调返回后，`rt.Run` 开始执行停机流程。要同时服务多个客户端，请保持事件循环运行，每次调用 `Accept` 前都用 `PrepareOpening` 准备一次新的握手。等待接入的请求和活动连接共用 `Capacity` 指定的名额。

根据传给 `OnError` 的 `ConnRef`，分别处理各个连接的握手错误。零值引用表示 UDP 服务发生了不可恢复的错误。[正常停机](transport.md#closing-a-connection-or-the-service)时，服务会为每个尚未完成的连接请求报告 `urex.ErrClosed`，并附上对应的引用。

## 遇到背压时写入应答

握手完成后，遥测服务端就可以确认已有的订阅。将 `OnEstablished` 中的 `rt.Stop()` 替换为 `flight, ok := ref.Flight()`。如果 `ok` 为 `true`，请调用 `openReply(flight)` 打开一条单向流。

下面是 `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)` 的函数体。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

为了让客户端判断应答是否完整，服务端在 `"ok"` 的两个字节前加上长度前缀，用四个字节按大端序编码消息体长度。

订阅可能在两次写入之间到期，因此服务端向 `Service.Append` 传入两个回调函数。每次尝试写入前，`grant` 都会检查 `msg.allowed`。请求结束时，`done` 记录累计接纳的字节数和最终错误。如果写入成功或应用撤销了写入权限，回调还会关闭流的写入端。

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

发送应答时，使用 `openReply` 返回的写入句柄 `w`。在事件循环中创建 `msg := &reply{allowed: true}`，调用 `msg.send(svc, w)` 并检查返回的错误。

`Append` 返回 `nil` 表示请求已入队，后续重试由服务负责。在 `done` 执行之前，请保持 `data` 不变。如果 `Append` 返回错误，请求仍由调用方持有，服务不会调用 `done`。

### 写入受阻后如何恢复

对于每次[写入尝试](service_write_linux.go)，服务用 [kont](https://pkg.go.dev/code.hybscloud.com/kont) 描述操作，再用 [takt](https://pkg.go.dev/code.hybscloud.com/takt) 在驱动 urex 事件循环的 goroutine 上执行。

例如，将 `OpeningConfig.StreamSendBufferSize` 设为 `4` 时，缓冲区恰好只能容纳头部，服务内部的第一次写入返回 `(4, iox.ErrWouldBlock)`。

根据 [iox](https://pkg.go.dev/code.hybscloud.com/iox) 的约定，这个结果同时反映了写入进度和背压。服务在 [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) 的残余状态中记录累计接纳的字节数，据此确定**从哪里继续写入**。即使 QUIC 重传了头部，下一次写入仍从 `data[4:]` 开始。

收到确认（ACK）后，缓冲区可能会为剩余的两个字节腾出空间。**是否允许继续写入**仍取决于当前的订阅状态。每次重试前，服务都会在同一个事件循环中调用 [`cove.Req`](https://pkg.go.dev/code.hybscloud.com/cove#Req) 类型的谓词 `grant`。

| 写入头部后发生的事件 | 完成回调 | 本地已接纳的数据 |
| --- | --- | --- |
| 收到 ACK 后缓冲区腾出空间，订阅仍然有效。 | `done(6, nil)` | 头部和 `"ok"` |
| 订阅在下一次写入前到期。 | `done(4, zqic.ErrAppendDenied)` | 仅头部 |

订阅到期时，在事件循环中将 `msg.allowed` 设为 `false`，调用 `svc.Wake()` 并检查返回值。调用成功后，即使套接字处于空闲状态，服务也会安排检查所有待处理请求的写入权限。

要验证订阅到期策略的变更，可以在写入头部后分别测试 `msg.allowed` 的两种取值，并将传给 `done` 的参数与上表中的两种结果对照。

无论哪种情况，`w.CloseWrite()` 都请求在偏移量 `n` 处发送 FIN，该偏移量等于传给 `done` 的累计字节数。用新流发送下一条应答，可以避免客户端把新应答的字节当成上一条消息缺失的内容。

## 读取带长度前缀的消息

即使服务端已经执行了 `done(6, nil)`，客户端应用也可能还没读取任何字节。QUIC 按顺序交付同一条流上的字节，因此客户端可以先读取长度前缀，再解码消息体。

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

如果 `Readable(4)` 返回 `iox.ErrWouldBlock`，请将控制权交还事件循环。头部收齐或流结束时，在 `OnReadable` 中重试 `readLength`。等待不会增加接收额度。流和连接的接收额度都必须至少为四个字节。

例如，如果流在头部的第三个字节后结束，`readLength` 会返回 `io.EOF`，但不会消费这三个字节。请用 `Peek` 查看这些字节，调用 `Consume(3)` 释放它们，然后丢弃这条不完整的消息。

读完头部后，为每条流记录消息体的剩余字节数（本例为 `2`）。消息体可能已经到达，请立即调用 `Peek`。从借用的只读切片中只解码或复制属于当前消息的字节，再调用 `Consume(n)` 释放已处理的字节。

[持续读取直到流结束](transport.md#receive-grants-and-stream-retirement)。如果返回 `iox.ErrWouldBlock`，请保存剩余字节数，并在 `OnReadable` 中继续读取。如果消息体尚未收齐就收到 `io.EOF`，请丢弃这条不完整的消息。

对于使用 [sess](https://pkg.go.dev/code.hybscloud.com/sess) 的客户端，一条完整的应答对应一次[接收操作](agents/host/retries.md#deliver-a-typed-result)。请让该操作保持挂起，等应用解码出完整的值后，再用 `"ok"` 恢复一次。如果流提前结束，请丢弃挂起的接收操作，并为下一条流发起新的接收操作。

### 客户端能从应答中知道什么

客户端可能先收到 FIN，随后才收到流中的部分数据。假设客户端已读完四字节头部并收到了 FIN，但消息体的两个字节都还没到达。最终偏移量可以帮助客户端区分应答截断和数据延迟。

| `r.FinalSize()` | `r.Peek()` 返回的错误 | 客户端操作 |
| --- | --- | --- |
| `(4, true)` | `io.EOF` | 流在头部之后就结束了。丢弃不完整的应答。 |
| `(6, true)` | `iox.ErrWouldBlock` | 还缺两个字节。在 `OnReadable` 中继续读取。 |

客户端解码出 `"ok"` 后，可以确定服务端曾经确认过订阅。此时订阅可能已经到期。如果客户端需要在使用时检查订阅是否有效，请在应答中加入到期时间，并在协议中约定如何处理时钟偏差。

## 限制并发流数

本例中，服务端为每条应答打开一条新的单向流。由于入站流的数量上限由客户端设定，服务端有时需要等待才能打开下一条流。

### 本端发起的流

`OpenUniStream` 返回 `zqic.ErrStreamLimit` 时，调用 [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream)。返回 `nil` 时立即重试。返回 `iox.ErrWouldBlock` 时，等对端提高上限后在 `wake` 中重试。等待期间不会预留流 ID。

### 对端发起的流

例如，客户端可以一次只接收一条单向流。先用 `p := zqic.DefaultTransportParams()` 初始化参数。将 `InitialMaxStreamsUni` 保持为零，并将 `InitialMaxStreamDataUni` 和 `InitialMaxData` 都设为至少四个字节，以便接收头部。将 `&p` 传给 `OpeningConfig.Params`。

然后在 `OnEstablished` 中调用 [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams)。收到 FIN 后若仍未消费最后一个字节，下一条流就需要等待。缩小窗口不会收回已授予的额度。

## 发送 DATAGRAM

服务端可以在同一连接上发送实时读数，无需再打开新的流。如果只关心最新的测量值，可以将每个采样值放在单独的 QUIC DATAGRAM 中发送。DATAGRAM 保留消息边界，因此应用可以省去长度前缀。DATAGRAM 丢失后，QUIC 不会重传。

- 要接收 DATAGRAM，请在 `OpeningConfig.Params` 中将 `MaxDatagramFrameSize` 设为正值。指定 `Params` 会替换建立连接时使用的默认参数，请一并设置流数和字节数上限。
- 发送前调用 `limit, ok := flight.MaxDatagramPayload()`。当 `ok` 为 `true` 且 `len(data) <= limit` 时，调用 `flight.QueueDatagram(data)`。入队成功时数据已复制，可以立即复用缓冲区。

## 发送受阻时如何重试

向流写入数据或发送 DATAGRAM 时，如果调用返回 `iox.ErrWouldBlock`，请先确认已经接纳了多少数据。例如，如果 `w.Write(data)` 返回 `(4, iox.ErrWouldBlock)`，调用方可以复用前四个字节的存储空间，但必须保留 `data[4:]`，以便在 `OnWritable` 中继续写入。

| 调用 | 本地结果 | 重试方式 |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | 写入端已复制前 `n` 个字节。 | 在已配置的 `OnWritable` 回调中只写入 `data[n:]`。 |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | 写入句柄正忙或队列已满，请求未入队。 | 如果 `w` 正忙，在上一次追加写入的 `done` 中重新提交整个请求。如果服务队列已满，等有请求完成并腾出空位后再重试。 |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | 队列已满，未复制任何字节。队列腾出空位时不会触发回调。 | 可以改发下一次采样值。如果仍需发送原样本，等定时器触发或其他应用事件到来后，在事件循环中重新提交整个样本。 |

只有 `Write` 或 `Writable` 受阻时才会请求 `OnWritable` 回调。`Append` 一旦入队，服务会自行重试，已有的等待仍然有效。详见[各项操作由谁重试](agents/host/retries.md)。

## 运行示例和测试

要验证上述行为，请在仓库根目录运行以下检查。可通过 [Go 源码索引](agents/source.md) 查找各项操作的实现。

1. 运行[套接字示例](example_linux_test.go)和写入权限测试。`TestServiceFramedAppend` 验证对端在第一条流上只收到头部，在下一条流上收到完整应答。
2. 在 IPv4 和 IPv6 上验证[双向 TLS 认证、流和 DATAGRAM](service_opening_linux_test.go)。
3. 检查套接字空闲或接收方保留最后一个字节时的[流数额度](service_linux_test.go)。
4. 检查停机和提交队列容量受限时的行为。在 `TestServiceRuntimeStopAfterAppend` 中，写入端接纳了四个字节，完成回调随即停止运行时。对端一个字节也没收到。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(GuardedAppend|FramedAppend|AppendWritable))$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[验证](agents/verification.md) · [基准测试](agents/verification.md#hosted-benchmarks) · [数据包保护](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
