# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zqic` は Go のクライアントとサーバー向けの QUIC v1 実装です。リクエストとその応答には、信頼性のある双方向ストリームを使います。プレイヤーの位置のように最新の値だけが必要なデータは、同じ接続で DATAGRAM を使って送れます。

Linux では、`Service` を使って複数の接続で 1 つの UDP ソケットを共有できます。1 つの goroutine が [urex](https://pkg.go.dev/code.hybscloud.com/urex) のイベントループを実行し、TLS 1.3 ハンドシェイク、パケットの送受信、タイムアウト、コールバックを処理します。コールバックがブロックすると、このループで処理するすべての接続に遅延が生じます。

## インストール

```sh
go get code.hybscloud.com/zqic
```

Go 1.27 以降を使用してください。サービスは io_uring を有効にした Linux 6.18 以降で動作し、amd64、arm64、riscv64、loong64 に対応しています。arm64 の既定のビルドには FEAT_LSE2 が必要です。既定のリング用に 64 MiB のメモリをロックできるようにしてください。

## urex で接続を 1 件受け付ける

このサーバーは `127.0.0.1:4433` で接続を 1 件受け付け、合意したアプリケーションプロトコルを表示して終了します。次の 2 つのコードブロックを順につなげると `func serve(ctx context.Context, cert tls.Certificate) error` の本体になります。ECDSA または Ed25519 の証明書とその秘密鍵を渡してください。

`svc.Middleware()` を一度だけ登録します。[sock](https://pkg.go.dev/code.hybscloud.com/sock) で UDP ソケットをバインドし、そのファイル記述子を `BindFD` に渡します。成功するとサービスがソケットの所有権を引き継ぎ、終了時に閉じます。`Wake` を含むサービスのすべてのメソッドは、イベントループを実行する goroutine から呼び出します。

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

イベントループの開始前に TLS ハンドシェイクを準備します。`Accept` が成功すると、サービスが接続枠を 1 つ確保し、`opening` の所有権を引き継ぎます。失敗した場合、呼び出し側は再試行するか `opening` を閉じます。ハンドシェイクは `rt.Run` が進めます。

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

クライアントにサーバー名と信頼するルート証明書のプールを設定し、ALPN の候補に `example/1` を加えます。成功するとサーバーは `example/1` と表示します。クライアントが `different/1` だけを提示した場合は、`OnError` がループの実行をキャンセルし、`serve` が TLS エラーを返します。

この例では `rt.Stop()` でランタイム全体の停止を要求します。コールバックが戻ると `rt.Run` が終了処理を進めます。複数のクライアントに対応するには、ループを止めず、`Accept` を呼ぶ前に毎回 `PrepareOpening` で新しいハンドシェイクを準備します。`Capacity` は、受け付け待ちの枠と接続中の枠の合計に合わせて設定します。

`OnError` では、`ConnRef` を使ってハンドシェイクに失敗した接続だけを処理し、ほかのクライアントとの接続を維持します。ゼロ値は UDP の入出力を継続できないエラーを示します。正常に終了する際も、接続の確立を待っている要求ごとに、その参照とともに `urex.ErrClosed` が通知されます。[接続またはサービスの終了](transport.md#closing-a-connection-or-the-service)

クライアント側では `ClientRole` と `Dial` を使います。認証済みの接続を引き継ぐには `Adopt` を使います。[クライアントとサーバーの設定](transport.md#running-on-urex)

## バッファが埋まったときの応答の書き込み

応答を送るには、`OnEstablished` の `rt.Stop()` を `flight, ok := ref.Flight()` に置き換えます。`ok` が `true` なら、次の関数 `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)` で単方向ストリームを開きます。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

応答は、長さを表すビッグエンディアンの 4 バイトと、それに続く `"ok"` で構成されます。イベントループ上で `msg := &reply{allowed: true}` を作成し、`openReply` が返したライター `w` を使って `msg.send(svc, w)` を呼びます。サービスは書き込みを試みるたびに `grant` で許可を確認します。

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

`Append` が `nil` を返すと、要求はサービスのキューに入っています。`done` が呼ばれるまで `data` を変更せずに保持します。`OpeningConfig.StreamSendBufferSize` を `4` に設定すると、ヘッダーだけで送信バッファがいっぱいになります。

| ヘッダーを書き込んだ後の状況 | 完了時の呼び出し | ローカルで受け付けたデータ |
| --- | --- | --- |
| 確認応答（ACK）で空きができ、送信許可も引き続き有効。 | `done(6, nil)` | ヘッダーと `"ok"` |
| ペイロードの書き込みを待つ間に、イベントループ上で `msg.allowed` を `false` に変更して `svc.Wake()` を呼ぶ。 | `done(4, zqic.ErrAppendDenied)` | ヘッダーのみ |

`done` の `n` は、送信側が受け付けたバイト数です。コールバックで成功が通知された時点では、まだペイロードが相手に届いていないことがあります。

この例では `w.CloseWrite()` がストリームの最終オフセットを `n` に設定します。許可を取り消してもヘッダーは相手に届くことがあります。次の応答が未完のメッセージの続きとして読まれないように、新しいストリームで送ります。

再試行する範囲は、どの呼び出しが `iox.ErrWouldBlock` を返したかで決まります。

- `Append` の場合、ライターが使用中かキューが満杯で、要求は受け付けられていません。この要求に対して `done` は呼ばれません。空きができたら同じ `w` で要求全体を再試行します。
- `w.Write(data)` を直接呼んで `n` バイトが受け付けられた場合は、`OnWritable` で残りの `data[n:]` だけを再試行します。

[許可を確認する書き込み](transport.md#guarded-stream-writes) · [iox による書き込みの再開](transport.md#resuming-a-write-with-iox)

## 長さを先頭に付けたメッセージを読む

QUIC はストリームごとにバイトを送信順に届けます。メッセージの区切りはアプリケーションが決めます。`OpeningConfig.OnReadable` で受け取ったリーダーを `func readLength(r zqic.StreamReader) (uint32, error)` に渡します。ヘッダーが `Peek` の返す 2 つのスライスにまたがる場合でも、読み取りに成功するとちょうど 4 バイト進みます。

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

`Readable(4)` が `iox.ErrWouldBlock` を返したら、イベントループに制御を戻します。ヘッダーがそろうかストリームが終了したら、`OnReadable` で再試行します。待つだけでは受信枠は増えません。ストリームと接続の両方に 4 バイト分の受信枠が必要です。

ストリームごとにペイロードの残りバイト数（初期値はこの例では `2`）を記録します。すでにペイロードが届いている場合があるので、すぐに `Peek` を呼びます。借用した読み取り専用スライスから、現在のメッセージに属する部分だけをデコードまたはコピーし、`Consume(n)` で処理したバイト数だけ読み進めます。

ストリームが終了するか `iox.ErrWouldBlock` が返るまで読み続けます。ペイロードの途中で読み取りがブロックされたら、残りバイト数を保存し、次の `OnReadable` でペイロードの読み取りを再開します。

ヘッダーやペイロードがそろう前に `io.EOF` が返ったら、残りのバイトを読み捨て、そのメッセージを破棄します。先ほどの例でヘッダーだけが届いた場合もこのように処理します。[ストリームの読み取り](transport.md#receive-grants-and-stream-retirement)

## 同時に開けるストリーム数を制限する

### 送信側でストリームを開く

`OpenUniStream` が `zqic.ErrStreamLimit` を返したら、[`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream) を呼びます。戻り値が `nil` ならすぐに再試行します。`iox.ErrWouldBlock` なら、相手が上限を引き上げたときに `wake` 内で再試行します。待機中にストリーム ID は予約されません。

### 受信側でストリーム数を制限する

単方向ストリームを一度に 1 本だけ受け付けるには、`p := zqic.DefaultTransportParams()` でパラメーターを初期化します。`InitialMaxStreamsUni` はゼロのままにし、ヘッダーを受信できるよう `InitialMaxStreamDataUni` と `InitialMaxData` をそれぞれ 4 バイト以上に設定します。`OpeningConfig.Params` に `&p` を渡します。

`OnEstablished` で [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) を呼びます。FIN の後も最後の 1 バイトを保持している間は、相手は次のストリームを開けません。ウィンドウを縮小しても、すでに相手に与えた枠は有効です。

## DATAGRAM を送る

QUIC DATAGRAM は 1 件につき 1 つのメッセージを運びます。QUIC は失われた DATAGRAM を再送しません。

- 受信するには、`OpeningConfig.Params` の `MaxDatagramFrameSize` に正の値を設定します。`Params` を指定すると接続開始時の既定値が置き換わるため、ストリーム数とバイト数の上限も設定してください。
- 送信前に `limit, ok := flight.MaxDatagramPayload()` を実行します。`ok` が `true` で `len(data) <= limit` なら、`flight.QueueDatagram(data)` を呼びます。成功時点でキューにデータがコピーされているので、バッファをすぐに再利用できます。

[DATAGRAM の上限とキューの戻り値](transport.md#unreliable-datagrams)

## 実行例とテスト

リポジトリのルートで次のコマンドを順に実行します。

1. [ソケットの使用例](example_linux_test.go)と書き込み許可のテストを実行します。`TestServiceFramedAppend` は、相手が最初のストリームでヘッダーだけを受け取り、次のストリームで完全な応答を受け取ることを確認します。
2. IPv4 と IPv6 での [TLS 相互認証、ストリーム、DATAGRAM](service_opening_linux_test.go) を検証します。
3. ソケットがアイドル状態のときと、読み手が最後の 1 バイトを保持しているときの[ストリーム数の制御](service_linux_test.go)を確認します。
4. 終了時と送信要求を投入できないときの動作を確認します。`TestServiceRuntimeStopAfterAppend` では、送信側が 4 バイトを受け付けた直後に完了コールバックでランタイムを停止します。相手には 1 バイトも届きません。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[検証](agents/verification.md) · [ベンチマーク](agents/verification.md#hosted-benchmarks) · [パケット保護](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
