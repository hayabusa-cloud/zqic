# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` 在 [urex](https://pkg.go.dev/code.hybscloud.com/urex) 事件循环上运行 QUIC v1 客户端和服务端。多个连接可以共用一个 UDP 套接字，由同一个 goroutine 处理 TLS 1.3、数据包收发和超时。请求和应答可以走可靠流。如果下一次更新就能取代本次数据，例如玩家的当前位置，还可以在同一连接上用 QUIC DATAGRAM 发送。

## 安装

```sh
go get code.hybscloud.com/zqic
```

请使用 Go 1.27 或更高版本。urex 服务运行在启用了 io_uring 的 Linux 6.18 或更高版本上，支持 amd64、arm64、riscv64 和 loong64。默认的 arm64 构建要求 CPU 支持 FEAT_LSE2。请为默认的 io_uring 实例预留 64 MiB 可锁定内存。

## 在 urex 上接入一个客户端

这个服务端监听 `127.0.0.1:4433`，打印协商出的应用层协议后退出。下面两段代码依次组成 `func serve(ctx context.Context, cert tls.Certificate) error` 的函数体。请传入 ECDSA 或 Ed25519 证书及其私钥。

将 `svc.Middleware()` 挂载一次，用 [sock](https://pkg.go.dev/code.hybscloud.com/sock) 绑定 UDP 套接字。`BindFD` 成功后，服务接管套接字，直到运行时完成关闭。所有服务调用（包括 `Wake`）都应在驱动 urex 的 goroutine 上执行。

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

在启动事件循环前准备好握手。`Accept` 成功后会接管握手所需的资源，并预留一个连接名额。`rt.Run` 负责推进握手。

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS: &tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"example/1"},
	},
	OnEstablished: func(_ zqic.ConnRef, state zqic.PeerState) {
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

在客户端配置服务端名称和可信的根证书池，并将 `example/1` 加入 ALPN 列表。握手成功后，服务端打印 `example/1`。如果客户端只提供 `different/1`，`OnError` 会取消本次运行，`serve` 随即返回 TLS 错误。

要在同一个套接字上服务多个客户端，请保持事件循环运行，为每个客户端分别准备握手并调用 `Accept`。等待接入的请求和现有连接共用 `Capacity` 个名额。通过 `OnError` 收到的 `ConnRef` 可单独处理某个连接的错误。零值引用表示 UDP 收发服务已无法继续运行。客户端使用 `ClientRole` 和 `Dial`。对于已通过认证的连接，可用 `Adopt` 接管。[客户端与服务端配置](transport.md#running-on-urex)

## 遇到背压时写入应答

在上面的服务端示例中，将 `OnEstablished` 的第一个参数命名为 `ref`，并将 `rt.Stop()` 替换为 `flight, ok := ref.Flight()`。如果 `ok` 为 `true`，请在事件循环中用下面的函数打开一条单向流发送应答。函数返回 `(zqic.StreamWriter, error)`。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

用返回的 `w` 发送 `"ok"`，前面加上四字节的大端长度字段。应用状态 `session` 由事件循环独占。将 `session.mayReply` 的初始值设为 `true`。服务在每次尝试写入前都会检查这个值。

```go
data := []byte{0, 0, 0, 2, 'o', 'k'}
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
	if err == nil || err == zqic.ErrAppendDenied {
		session.closeErr = w.CloseWrite()
	}
}
return svc.Append(w, data, grant, done)
```

如果 `Append` 返回 `nil`，请保持数据不变，直到 `done` 被调用。将 `OpeningConfig.StreamSendBufferSize` 设为 `4` 时，头部恰好填满原本为空的缓冲区。

- 如果仍允许写入，收到确认（ACK）后便有空间写入 `"ok"`，服务随即调用 `done(6, nil)`。
- 要在消息体等待写入时撤销权限，请在事件循环中将 `session.mayReply` 设为 `false` 并调用 `svc.Wake()`。服务会调用 `done(4, zqic.ErrAppendDenied)`。对端仍可能收到头部。

`n` 表示本地已接纳的字节数，包括头部。两种情况下，`w.CloseWrite()` 都会在该偏移量处结束流。请用新流发送下一条应答，以免接收方把它当成上一条未完成消息的后续内容。

如果写入句柄正忙或队列已满，`Append` 会返回 `iox.ErrWouldBlock`，不会调用 `done`。等有空位时，在同一个 `w` 上重试整个请求。如果直接调用 `w.Write(data)` 得到 `n, iox.ErrWouldBlock`，只需重试 `data[n:]`。[检查权限的写入](transport.md#guarded-stream-writes) · [用 iox 恢复写入](transport.md#resuming-a-write-with-iox)

## 读取带长度前缀的消息

QUIC 在每条流内按顺序交付字节。在 `OpeningConfig.OnReadable` 中，将读取句柄传给 `func readLength(r zqic.StreamReader) (uint32, error)`。如果四字节头部跨越环形接收缓冲区的末尾，函数会从 `Peek` 返回的两个切片中拼出头部。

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

记下消息体长度（本例为 `2`），立即调用 `Peek`，因为消息体可能已经到达。先从借用的只读切片中逐段解码或复制数据，再调用 `Consume(n)` 释放已处理的字节。继续读取，直到返回 `iox.ErrWouldBlock` 或流结束。如果头部或消息体尚未收全就收到 `io.EOF`，请消费剩余字节并丢弃这条消息。[读取流](transport.md#receive-grants-and-stream-retirement)

## 限制并发流数

- 如果 `OpenUniStream` 返回 `zqic.ErrStreamLimit`，请调用 [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream)。返回 `nil` 时立即重试。返回 `iox.ErrWouldBlock` 时，等对端提高上限后在 `wake` 中重试。
- 要一次只接收一条对端发起的单向流，请用 `p := zqic.DefaultTransportParams()` 初始化参数。将 `InitialMaxStreamsUni` 保持为零，并设置 `InitialMaxStreamDataUni` 和 `InitialMaxData`，确保两者都足够接收头部。将 `&p` 传给 `OpeningConfig.Params`，然后在 `OnEstablished` 中调用 [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams)。收到 FIN 后若仍未消费最后一个字节，下一条流就需要等待。缩小窗口不会收回已授予的额度。

## 发送 DATAGRAM

每个 DATAGRAM 承载一条消息，传输途中可能丢失。要接收 DATAGRAM，请在 `OpeningConfig.Params` 中将 `MaxDatagramFrameSize` 设为正值。指定 `Params` 会替换默认传输参数，请一并设置流数和字节数上限。发送前，用 `limit, ok := flight.MaxDatagramPayload()` 检查大小限制以及是否允许发送。`flight.QueueDatagram(data)` 成功时已复制有效载荷，发送方可以立即复用缓冲区。[DATAGRAM 大小限制与入队结果](transport.md#unreliable-datagrams)

## 运行示例和测试

在仓库根目录运行以下命令。第一条运行[套接字示例](example_linux_test.go)并验证写入权限的保留与撤销。`TestServiceFramedAppend` 验证对端在第一条流上只收到头部，在下一条流上收到完整消息。第二条在 IPv4 和 IPv6 上验证[双向 TLS 认证、流和 DATAGRAM](service_opening_linux_test.go)。最后一条检查套接字空闲或接收方保留最后一个字节时的[流数额度](service_linux_test.go)。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
```

[验证](agents/verification.md) · [基准测试](agents/verification.md#hosted-benchmarks) · [数据包保护](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
