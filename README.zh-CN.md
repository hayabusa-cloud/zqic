# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://img.shields.io/badge/coverage-CI_artifacts-blue)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | **简体中文** | [Español](README.es.md) | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` 在 `urex` 事件循环中处理 QUIC 连接。Go 客户端和服务端都可以通过 Linux io_uring 在同一个 UDP 套接字上处理多个连接。需要应答的请求可以走可靠字节流，能被下一次更新替代的位置信息则可以用 QUIC DATAGRAM 发送。两端都导入 `code.hybscloud.com/zqic`。

## 用 urex 运行 QUIC 服务端

下面两段代码按顺序组成 `func serve(ctx context.Context, serverTLS *tls.Config) error` 的函数体。为 `serverTLS` 配置静态 ECDSA 或 Ed25519 证书，将 `NextProtos` 设为 `[]string{"example/1"}`。先把服务挂载到运行时，再用 `code.hybscloud.com/sock` 将套接字绑定到回环地址。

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

addr := &sock.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4433}
socket, err := sock.ListenUDP("udp4", addr)
if err != nil {
	return err
}
if err := svc.BindFD(socket.FD().Raw()); err != nil {
	_ = socket.Close()
	return err
}
```

`BindFD` 成功后，套接字归服务所有，运行时会在关闭时释放它。进入事件循环之前，先准备 TLS，再调用一次 `Accept` 等待下一个客户端。`PrepareOpening` 需要使用提供 `crypto/tls.QUICConn.PrepareOwner` 的栈编译器。

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS:  serverTLS,
	OnEstablished: func(_ zqic.ConnRef, state tls.ConnectionState) {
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

在客户端配置信任的服务端证书颁发机构和与证书匹配的服务端名称，将 `example/1` 加入 ALPN 列表，然后连接 `127.0.0.1:4433`。握手成功后，服务端打印 `example/1` 并退出。如果客户端只提供 `different/1`，`OnError` 会取消运行上下文，`serve` 随即返回 TLS 错误。

在处理多个连接的服务端，一次握手失败后，其他连接仍可继续工作。通过 `OnError` 收到的 `ConnRef` 定位失败的连接，根据并发连接数设置 `Capacity`，并为每个新客户端单独准备一次 `Accept`。引用为零值时，表示 UDP 收发服务遇到了终止错误。客户端使用 `ClientRole`，将本地和对端地址传给 `Dial`。若其他组件已经完成连接认证，可用 `Adopt` 接管。[客户端与服务端配置](transport.md#running-on-urex)

## 在缓冲区写满时发送应答

在 `OnEstablished` 中，用 `flight, ok := ref.Flight()` 取得连接对应的 `flight`。如果 `ok` 为 `true`，就可以调用 `flight.OpenUniStream()` 为应答打开一条流。下面的代码向这条流写入六字节。应用的发送权限 `session.mayReply` 初始为 `true`，事件循环每次恢复写入时都会重新检查它。

```go
w, err := flight.StreamWriter(stream.ID)
if err != nil {
	return err
}
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
}
return svc.Append(w, []byte("abcdef"), grant, done)
```

`Append` 返回 `nil` 表示服务已经接下请求。在 `done` 被调用之前，请保持数据不变。若将 `OpeningConfig.StreamSendBufferSize` 设为 `4`，第一次写入可以接纳 `abcd`。当缓冲区腾出空间时，如果仍有发送权限，`done` 会记录已接纳的六字节和 `nil` 错误。如果应用在接纳四字节后撤销权限，请在事件循环中调用 `svc.Wake()`。此时 `done` 会收到 `4` 和 `zqic.ErrAppendDenied`。

这个计数表示本地已接纳的字节数。如果同一写入句柄上还有未完成的请求，或写入队列已满，`Append` 会立即返回 `iox.ErrWouldBlock`。整个请求仍归调用方，可在之后重试。只有接纳了请求，服务才会调用 `done`。若直接调用 `w.Write`，请根据返回的字节数，只重试 `data[n:]`。[检查权限的写入](service_write_linux.go) · [用 iox 恢复写入](transport.md#resuming-a-write-with-iox)

## 接收消息

流按顺序传输字节。应用自行决定如何划分 `sess` 消息。例如，可以在每条消息前加上它的字节长度。`StreamReader.Peek` 将当前可读的数据分成至多两个切片。解码或复制用到的字节，再用 `Consume(n)` 消费这段前缀，等消息收全后再继续执行接收方的会话。如果应用需要确认对端已处理请求，可以等待对端的应答。[读取流](transport.md#receive-grants-and-stream-retirement)

如果带长度前缀的消息只写了一部分就要放弃，请调用 `w.CloseWrite()`，在新流上发送下一条消息。复用原来的流时，接收方可能把下一条消息的字节当作上一条消息的后续内容。收到 FIN 时，接收方应丢弃尚未收全的消息。

每个 DATAGRAM 承载一条完整消息，在传输途中可能丢失。对端通告 `MaxDatagramFrameSize` 后，可先用 `flight.MaxDatagramPayload()` 查询上限，再用 `flight.QueueDatagram(data)` 将整条更新放入队列。调用成功时，服务已复制有效载荷，发送方可以立即复用缓冲区。[DATAGRAM 大小限制与入队结果](transport.md#unreliable-datagrams)

## 安装与示例

本模块要求 Go 1.27 或更高版本。`urex` 服务需要启用 io_uring 的 Linux 6.18 或更高版本。请为上例使用的默认环预留 64 MiB 可锁定内存。

```sh
go get code.hybscloud.com/zqic
```

在 `zqic` 仓库根目录运行以下命令。第一条运行套接字示例，并验证保留和撤销写入权限两种情形。第二条验证客户端和服务端通过 IPv4 和 IPv6 完成双向认证、交换流数据和 DATAGRAM，也会检查服务端拒绝 ALPN 不匹配的客户端后，能否继续在同一个套接字上接入下一个客户端。[套接字示例](example_linux_test.go) · [客户端与服务端测试](service_opening_linux_test.go)

```sh
go test -v -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
ZQIC_REQUIRE_OWNER_TLS=1 go test -v -count=1 -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[验证](agents/verification.md) · [数据包保护](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
