# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zqic` は [urex](https://pkg.go.dev/code.hybscloud.com/urex) のイベントループ上で QUIC v1 クライアントとサーバーを動かします。1 つの UDP ソケットを複数の接続で共有し、1 つの goroutine が TLS 1.3、パケットの送受信、タイムアウトを処理します。要求と応答には信頼性のあるストリームを使います。プレイヤーの位置のように次の更新で置き換えられるデータは、同じ接続で QUIC DATAGRAM を使って送れます。

## インストール

```sh
go get code.hybscloud.com/zqic
```

Go 1.27 以降を使用してください。urex サービスは io_uring を有効にした Linux 6.18 以降で動作し、amd64、arm64、riscv64、loong64 に対応しています。arm64 の既定のビルドには FEAT_LSE2 が必要です。既定のリング用に 64 MiB のメモリをロックできるようにしてください。

## urex で接続を 1 件受け付ける

このサーバーは `127.0.0.1:4433` で接続を待ち受け、合意したアプリケーションプロトコルを表示して終了します。次の 2 つのコードブロックを順につなげると `func serve(ctx context.Context, cert tls.Certificate) error` の本体になります。ECDSA または Ed25519 の証明書とその秘密鍵を渡してください。

`svc.Middleware()` を一度だけ組み込み、[sock](https://pkg.go.dev/code.hybscloud.com/sock) で UDP ソケットをバインドします。`BindFD` が成功すると、ランタイムの終了処理が完了するまでサービスがソケットを所有します。`Wake` を含むサービスのすべてのメソッドは、urex を駆動する goroutine から呼び出します。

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

イベントループを開始する前にハンドシェイクを準備します。`Accept` が成功すると、サービスは準備済みのリソースを引き取り、接続枠を 1 つ確保します。ハンドシェイクは `rt.Run` が進めます。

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

クライアントにサーバー名と信頼するルート証明書のプールを設定し、ALPN の候補に `example/1` を加えます。成功するとサーバーは `example/1` と表示します。クライアントが `different/1` だけを提示した場合は、`OnError` が実行をキャンセルし、`serve` が TLS エラーを返します。

複数のクライアントを扱う場合は、ループを止めずにクライアントごとにハンドシェイクを準備して `Accept` を呼びます。受け付け待ちの枠と使用中の接続枠の合計には `Capacity` が適用されます。接続ごとのエラーは `OnError` に渡される `ConnRef` で識別できます。ゼロ値の場合は UDP の入出力を継続できません。クライアント側では `ClientRole` と `Dial` を使います。認証済みの接続を引き継ぐには `Adopt` を使います。[クライアントとサーバーの設定](transport.md#running-on-urex)

## バッファが埋まったときの応答の書き込み

上のサーバー例で `OnEstablished` の第 1 引数に `ref` という名前を付け、`rt.Stop()` を `flight, ok := ref.Flight()` に置き換えます。`ok` が `true` なら、イベントループ上で次の関数を呼んで応答用の単方向ストリームを開きます。戻り値は `(zqic.StreamWriter, error)` です。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

返された `w` を使い、`"ok"` の先頭に長さを表す 4 バイトのビッグエンディアン値を付けて送ります。アプリケーションの状態 `session` はイベントループだけが扱います。`session.mayReply` の初期値は `true` とし、サービスが書き込みを試みるたびにその値を確認します。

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

`Append` が `nil` を返したら、`done` が呼ばれるまでデータを変更せずに保持します。`OpeningConfig.StreamSendBufferSize` を `4` に設定すると、空のバッファがヘッダーだけでいっぱいになります。

- 許可が引き続き有効なら、確認応答（ACK）で空きができた時点で `"ok"` を受け付け、サービスが `done(6, nil)` を呼びます。
- ペイロードの書き込みを待つ間に許可を取り消すには、イベントループ上で `session.mayReply` を `false` に変更し、`svc.Wake()` を呼びます。サービスは `done(4, zqic.ErrAppendDenied)` を呼びます。ヘッダーは相手に届くことがあります。

`n` はヘッダーを含め、ローカルで受け付けたバイト数です。どちらの場合も `w.CloseWrite()` でその位置をストリームの末尾にします。次の応答が送信を取りやめたメッセージの続きとして読まれないように、新しいストリームで送ります。

ライターが使用中の場合やキューが満杯の場合、`Append` は `iox.ErrWouldBlock` を返し、`done` は呼ばれません。空きができたら同じ `w` で要求全体を再試行します。`w.Write(data)` が `n, iox.ErrWouldBlock` を返した場合は、残りの `data[n:]` だけを再試行します。[許可を確認する書き込み](transport.md#guarded-stream-writes) · [iox による書き込みの再開](transport.md#resuming-a-write-with-iox)

## 長さを先頭に付けたメッセージを読む

QUIC はストリームごとにバイトを送信順に届けます。`OpeningConfig.OnReadable` で受け取ったリーダーを `func readLength(r zqic.StreamReader) (uint32, error)` に渡します。4 バイトのヘッダーが受信リングの末尾と先頭に分かれている場合は、`Peek` が返す 2 つのスライスから読み取ります。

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

`Readable(4)` が `iox.ErrWouldBlock` を返したら、イベントループに制御を戻します。ヘッダーがそろうかストリームが終了したら、`OnReadable` で読み取りを再試行します。待つだけでは受信枠は増えません。ストリームと接続の両方に 4 バイト分の受信枠が必要です。

ペイロードの長さ（この例では `2`）を記録し、すぐに `Peek` を呼びます。すでにペイロードが届いている場合があります。借用した読み取り専用スライスから各断片をデコードまたはコピーしてから、`Consume(n)` で処理したバイト数だけ読み進めます。`iox.ErrWouldBlock` が返るかストリームが終了するまで繰り返します。ヘッダーやペイロードがそろう前に `io.EOF` が返ったら、残りのバイトを読み捨て、そのメッセージを破棄します。[ストリームの読み取り](transport.md#receive-grants-and-stream-retirement)

## 同時に開けるストリーム数を制限する

- `OpenUniStream` が `zqic.ErrStreamLimit` を返したら、[`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream) を呼びます。戻り値が `nil` ならすぐに再試行します。`iox.ErrWouldBlock` なら、相手が上限を引き上げたときに `wake` 内で再試行します。
- 相手が開始する単方向ストリームを一度に 1 本だけ受け付けるには、`p := zqic.DefaultTransportParams()` でパラメーターを初期化します。`InitialMaxStreamsUni` はゼロのままにし、`InitialMaxStreamDataUni` と `InitialMaxData` の両方にヘッダーを受信できるだけの枠を設定します。`OpeningConfig.Params` に `&p` を渡し、`OnEstablished` で [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) を呼びます。FIN の後も最後の 1 バイトを保持している間は、次のストリームを開けません。ウィンドウを縮小しても、すでに相手に与えた枠は有効です。

## DATAGRAM を送る

各 DATAGRAM は 1 件のメッセージを運び、途中で失われることがあります。受信するには `OpeningConfig.Params` の `MaxDatagramFrameSize` に正の値を設定します。`Params` を指定すると既定のトランスポートパラメーターが置き換わるため、ストリーム数とバイト数の上限も設定してください。送信前に `limit, ok := flight.MaxDatagramPayload()` でサイズ上限と送信の可否を確認します。`flight.QueueDatagram(data)` が成功した時点でペイロードはコピー済みなので、バッファをすぐに再利用できます。[DATAGRAM の上限とキューの戻り値](transport.md#unreliable-datagrams)

## 実行例とテスト

リポジトリのルートで次のコマンドを実行します。最初のコマンドでは[ソケットの使用例](example_linux_test.go)と書き込み許可を確認するテストを実行します。`TestServiceFramedAppend` は、相手が最初のストリームでヘッダーだけを受け取り、次のストリームで完全なメッセージを受け取ることを確認します。2 番目は IPv4 と IPv6 での [TLS 相互認証、ストリーム、DATAGRAM](service_opening_linux_test.go) を検証します。最後のコマンドでは、ソケットがアイドル状態のときと、読み手が最後の 1 バイトを保持しているときの[ストリーム数の制御](service_linux_test.go)を確認します。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
```

[検証](agents/verification.md) · [ベンチマーク](agents/verification.md#hosted-benchmarks) · [パケット保護](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
