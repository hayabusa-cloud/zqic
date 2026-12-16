# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zqic` は、Go のクライアントとサーバー向けの QUIC v1 実装です。Linux 版のサービスは [urex](https://pkg.go.dev/code.hybscloud.com/urex) 上で動作し、`io_uring` を使って UDP パケットを送受信します。

この API は、**局所的な推論**ができるように設計されています。送信操作ごとに、どこまでデータを受け付けるか、いつバッファを再利用できるか、誰が再試行するかが決まっています。開発者や [AI コーディングエージェント](AGENTS.md) は、これらの契約と共通のアプリケーションプロトコルに基づいて、各エンドポイントを個別に実装し、検証できます。

たとえばテレメトリーサーバーは、信頼性のあるストリームで購読の確認を送り、同じ接続上で、到達を保証しない DATAGRAM を使って測定値をリアルタイムに送信できます。通信の途中で購読期限が切れたら、サーバーは応答の書き込みを止められます。すでに書き込んだバイトは、その後もクライアントに届くことがあります。

## インストール

```sh
go get code.hybscloud.com/zqic
```

Go 1.27 以降を使用してください。サービスは `io_uring` を有効にした Linux 6.18 以降で動作し、amd64、arm64、riscv64、loong64 に対応しています。arm64 の既定のビルドには FEAT_LSE2 が必要です。既定のリング用に 64 MiB のメモリをロックできるようにしてください。

## urex でサーバーを動かす

`Service` では、複数の接続で 1 つの UDP ソケットを共有します。urex のイベントループを実行する 1 つの goroutine が、TLS 1.3 ハンドシェイク、パケットの送受信、タイムアウトの処理、コールバックの呼び出しを担当します。`Wake` を含むサービスのすべてのメソッドは、この goroutine から呼び出します。コールバックがブロックすると、このループで扱うすべての接続に遅延が生じます。

以下のサーバーは `127.0.0.1:4433` で接続を 1 件受け付け、合意したアプリケーションプロトコルを表示して終了します。次の 2 つのコードブロックを順につなげると `func serve(ctx context.Context, cert tls.Certificate) error` の本体になります。ECDSA または Ed25519 の証明書とその秘密鍵を渡してください。

### UDP ソケットをバインドする

ランタイムの作成時に `svc.Middleware()` を一度だけ登録します。[sock](https://pkg.go.dev/code.hybscloud.com/sock) でソケットをバインドし、ファイル記述子を `BindFD` に渡します。成功するとサービスがソケットの所有権を引き継ぎ、終了時に閉じます。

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

### 接続を受け付ける

TLS ハンドシェイクを準備し、`opening` を `Accept` に渡します。成功するとサービスが接続枠を 1 つ確保し、`opening` の所有権を引き継ぎます。失敗した場合は再試行するか、呼び出し側で閉じます。`rt.Run` の実行中にイベントループがハンドシェイクを進めます。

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

クライアント側では `ClientRole` と `Dial` を使います。サーバー名と信頼するルート証明書のプールを設定し、ALPN の候補に `example/1` を加えます。成功するとサーバーは `example/1` と表示します。クライアントが `different/1` だけを提示した場合は、`OnError` がループの実行をキャンセルし、`serve` が TLS エラーを返します。

認証済みの接続を引き継ぐには `Adopt` を使います。[クライアントとサーバーの設定](transport.md#running-on-urex)

### 複数のクライアントに対応する

この例では `rt.Stop()` でランタイム全体の停止を要求します。コールバックが戻ると `rt.Run` が終了処理を開始します。複数のクライアントに対応するには、ループを止めず、`Accept` を呼ぶ前に毎回 `PrepareOpening` でハンドシェイクを準備します。`Capacity` は、受け付け待ちの枠と接続中の枠の合計に合わせて設定します。

`OnError` に渡される `ConnRef` を使い、ハンドシェイクに失敗した接続ごとにエラーを処理します。ゼロ値の参照は、UDP の入出力を継続できないエラーを示します。正常終了時には、接続の確立を待っている要求ごとに、その参照とともに `urex.ErrClosed` が通知されます。[接続またはサービスの終了](transport.md#closing-a-connection-or-the-service)

## バッファが埋まったときの応答の書き込み

ハンドシェイクの完了時に既存の購読を確認する応答を送るには、`OnEstablished` の `rt.Stop()` を `flight, ok := ref.Flight()` に置き換えます。`ok` が `true` なら、新しい単方向ストリームを開きます。以下は `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)` の関数本体です。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

応答の先頭 4 バイトにペイロードの長さをビッグエンディアンで格納し、その後に `"ok"` の 2 バイトを続けます。イベントループ上で `msg := &reply{allowed: true}` を作成し、`openReply` が返したライター `w` を使って `msg.send(svc, w)` を呼びます。

`Service.Append` に 2 つのコールバックを渡します。書き込みを試みるたびに、`grant` が `msg.allowed` を参照して購読がまだ有効かどうかを確認します。要求の処理が終わると `done` が結果を記録し、書き込みに成功した場合と許可が下りなかった場合にストリームの書き込み側を閉じます。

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

`Append` が `nil` を返すと、要求はキューに入り、以降の再試行はサービスが引き受けます。`done` が呼ばれるまで `data` を変更せずに保持してください。`Append` がエラーを返した場合、要求は呼び出し側の手元に残り、その要求に対して `done` が呼ばれることはありません。

### 書き込みを再開するときの許可の確認

[サービス](service_write_linux.go)は書き込みの試行を 1 回ずつ [kont](https://pkg.go.dev/code.hybscloud.com/kont) の操作として表します。`OpeningConfig.StreamSendBufferSize` を `4` に設定すると、最初の書き込みでヘッダーがバッファを埋め、内部のライターが `(4, iox.ErrWouldBlock)` を返します。サービスは [iox](https://pkg.go.dev/code.hybscloud.com/iox) の契約に従って、この 4 バイトを進捗に含めてから、バッファに空きができるのを待ちます。

サービスは [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) の残余状態に、受け付けたバイト数の合計を保持します。この合計が書き込みの再開位置を決めます。QUIC がヘッダーを再送しても、次の書き込みは `data[4:]` から始まります。

確認応答（ACK）を受け取ると、バッファに空きができることがあります。`"ok"` の書き込みを許可するかどうかは、アプリケーションが決めます。サービスは書き込みを行うイベントループ上で [cove](https://pkg.go.dev/code.hybscloud.com/cove) を使い、その時点の `grant` を評価します。

| ヘッダーを書き込んだ後の状況 | 完了時の呼び出し | ローカルで受け付けたデータ |
| --- | --- | --- |
| 購読が有効なうちに ACK でバッファに空きができる。 | `done(6, nil)` | ヘッダーと `"ok"` |
| 購読期限が切れ、アプリケーションがイベントループ上で `msg.allowed` を `false` に変更し、`svc.Wake()` を呼ぶ。 | `done(4, zqic.ErrAppendDenied)` | ヘッダーのみ |

購読期限の扱いを変更したら、ヘッダーを書き込んだ後の `msg.allowed` の値を変えて、両方のケースで `done` に渡る `n` と `err` を確認します。`n` は、この応答の各試行で受け付けたバイト数の合計です。

この例では `w.CloseWrite()` でストリームの最終オフセットを `n` に確定します。許可を取り消しても、書き込み済みのヘッダーは取り消せません。次の応答が未完のメッセージの続きとして読まれないように、新しいストリームで送ります。

## 長さを先頭に付けたメッセージを読む

`done(6, nil)` が呼ばれた時点では、まだペイロードがクライアントに届いていないことがあります。QUIC はストリームごとにバイトを送信順に届けます。クライアントは先頭の長さフィールドを使って、応答が最後まで届いたかどうかを確認します。

`OpeningConfig.OnReadable` で受け取ったリーダーを `func readLength(r zqic.StreamReader) (uint32, error)` に渡します。ヘッダーが `Peek` の返す 2 つのスライスにまたがる場合でも、読み取りに成功するとちょうど 4 バイト進みます。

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

ペイロードの残りバイト数（この例では最初は `2` バイト）をストリームごとに記録します。すでにペイロードが届いている場合があるので、すぐに `Peek` を呼びます。借用した読み取り専用スライスから現在のメッセージに属する部分だけをデコードまたはコピーし、`Consume(n)` で処理したバイト数だけ読み進めます。

ストリームが終了するまで読み続けます。読み取りが `iox.ErrWouldBlock` を返したら、残りのバイト数を保存し、次の `OnReadable` で読み取りを再開します。

メッセージがそろう前に `io.EOF` が返ったら、残りのバイトを読み捨て、不完全なメッセージを破棄します。[ストリームの読み取り](transport.md#receive-grants-and-stream-retirement)

[sess](https://pkg.go.dev/code.hybscloud.com/sess) で受信側の役割を記述する場合は、ペイロードをデコードしている間、[受信操作](transport.md#guarded-stream-writes)を保留します。値がそろったら `"ok"` を渡して受信操作を一度だけ再開します。ヘッダーだけでストリームが終わった場合は、保留中の操作を破棄し、次のストリームで新たに受信を開始します。

### クライアントが応答から判断できること

ライターが 6 バイトすべてを受け付けてからクライアントが読み取るまでの間に、購読期限が切れたとします。クライアントが受け取るのは、購読が有効な場合と同じ `"ok"` です。クライアント側で期限切れを判定する必要がある場合は、アプリケーションプロトコルに有効期限を含め、時計のずれをどう扱うかを定める方法があります。

## 同時に開けるストリーム数を制限する

応答ごとに新しいストリームを使う場合、次のストリームを開ける時点は、相手が設定したストリーム数の上限に左右されます。

### 送信側でストリームを開く

`OpenUniStream` が `zqic.ErrStreamLimit` を返したら、[`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream) を呼びます。戻り値が `nil` ならすぐに再試行します。`iox.ErrWouldBlock` なら、相手が上限を引き上げたときに `wake` 内で再試行します。待機中にストリーム ID は予約されません。

### 受信側でストリーム数を制限する

単方向ストリームを一度に 1 本だけ受け付けるには、`p := zqic.DefaultTransportParams()` でパラメーターを初期化します。`InitialMaxStreamsUni` はゼロのままにし、ヘッダーを受信できるよう `InitialMaxStreamDataUni` と `InitialMaxData` をそれぞれ 4 バイト以上に設定します。`OpeningConfig.Params` に `&p` を渡します。

`OnEstablished` で [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) を呼びます。FIN の後も最後の 1 バイトを保持している間は、相手は次のストリームを開けません。ウィンドウを縮小しても、すでに相手に与えた枠は有効です。

## DATAGRAM を送る

最新の測定値だけが必要なら、サンプルごとに QUIC DATAGRAM を 1 つ使います。DATAGRAM はメッセージの境界を保つので、ストリームを開いたり、アプリケーション側で先頭に長さを付けたりする必要はありません。QUIC は失われた DATAGRAM を再送しません。

- 受信するには、`OpeningConfig.Params` の `MaxDatagramFrameSize` に正の値を設定します。`Params` を指定すると接続開始時の既定値が置き換わるため、ストリーム数とバイト数の上限も設定してください。
- 送信前に `limit, ok := flight.MaxDatagramPayload()` を実行します。`ok` が `true` で `len(data) <= limit` なら、`flight.QueueDatagram(data)` を呼びます。成功時点でキューにデータがコピーされているので、バッファをすぐに再利用できます。

## 送信が一時的に止まったときの再試行

送信操作が `iox.ErrWouldBlock` を返したら、まず何バイト受け付けられたかを確認します。たとえば `w.Write(data)` が `(4, iox.ErrWouldBlock)` を返した場合は、`OnWritable` で `data[4:]` から書き込みを再開します。

| 呼び出し | 送信側の処理結果 | 次の操作 |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | 先頭の `n` バイトは受け付け済みです。 | 設定した `OnWritable` コールバックで残りの `data[n:]` だけを書き込みます。 |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | ライターが使用中かキューが満杯で、要求はキューに入っていません。 | 空きができたら同じ `w` で要求全体を再試行します。 |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | キューが満杯で、1 バイトもコピーされていません。 | 空きができたらサンプル全体をもう一度キューに入れるか、新しいサンプルを送ります。 |

## 実行例とテスト

リポジトリのルートで次のコマンドを実行します。[Go ソースコード索引](agents/source.md)から各操作の実装を参照できます。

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
