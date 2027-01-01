# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

Linux 上で [urex](https://pkg.go.dev/code.hybscloud.com/urex) と `io_uring` を使う Go の QUIC v1 実装です。

## 概要

`zqic` は、Go のクライアントとサーバー向けに QUIC v1 のトランスポートを実装したパッケージです。1 つの接続で、信頼性のあるバイトストリームとベストエフォートの QUIC DATAGRAM の両方を利用できます。Linux では urex のイベントループが TLS ハンドシェイク、UDP の送受信、プロトコルのタイムアウト処理を担います。

たとえば、テレメトリーサーバーはストリームで購読の確認を送り、測定値を 1 件ずつ DATAGRAM でリアルタイムに送信できます。応答の書き込み中に購読期限が切れた場合、サーバーは書き込みを中止できます。ライターがすでに受け付けたバイトは、その後もクライアントに届くことがあります。

サーバーは、ライターが受け付けたバイト数から次の書き込み位置を特定し、購読の状態から書き込みを続けてよいかを判断します。クライアントは先頭の長さフィールドから応答がそろったかどうかを判断します。このような**局所的な推論**ができるため、開発者や [AI コーディングエージェント](AGENTS.md) は、相手側のコールバックの実行を追わずに、共通のメッセージ形式に基づいて各エンドポイントを個別に実装し、テストできます。

## インストール

```sh
go get code.hybscloud.com/zqic
```

Go 1.27 以降を使用してください。サービスは `io_uring` を有効にした Linux 6.18 以降で動作し、amd64、arm64、riscv64、loong64 に対応しています。arm64 の既定のビルドには FEAT_LSE2 が必要です。

既定ではリングごとに 64 MiB のバッファを登録します。カーネルのキューの分も含め、既定の設定ではリングあたり 80 MiB を目安に `RLIMIT_MEMLOCK` を設定してください。同じユーザーで使用するすべてのリングを計算に含めます。[urex のメモリ見積もり例](https://github.com/hayabusa-cloud/urex/blob/v0.3.0/docs/performance.md#locked-memory)も参照してください。

## urex でサーバーを動かす

リポジトリのルートで次のコマンドを実行すると、[クライアントとサーバーのループバック通信](service_opening_linux_test.go)を試せます。テストでは証明書を自動生成し、以下のサーバー例と同様に [`PrepareOpening`](transport.md#opening-a-connection) を呼び出します。Go の FIPS 140 モードが有効な場合、この呼び出しはエラーを返します。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestServiceDirectOpening$' .
```

`udp4` と `udp6` の両方で `PASS` と表示されます。各テストでクライアントとサーバーが相互に認証し、DATAGRAM を交換して、ストリームで `"ordered"` を送受信します。

`Service` では、複数の接続で 1 つの UDP ソケットを共有します。urex のイベントループを実行する 1 つの goroutine が、TLS 1.3 ハンドシェイク、パケットの送受信、タイムアウトの処理、コールバックの呼び出しを担当します。`Wake` を含むサービスのすべてのメソッドは、この goroutine から呼び出します。コールバックがブロックすると、このループで扱うすべての接続に遅延が生じます。

まず、 `127.0.0.1:4433` で接続を 1 件受け付け、合意したアプリケーションプロトコルを表示して終了するサーバーを作成します。次の 2 つのコードブロックを順につなげると `func serve(ctx context.Context, cert tls.Certificate) error` の本体になります。ECDSA または Ed25519 の証明書とその秘密鍵を渡してください。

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

ソケットをバインドしたら、クライアントからの接続 1 件につき `PrepareOpening` を 1 回呼び出します。`Accept` が成功すると、サービスが接続枠を 1 つ確保し、`opening` の所有権を引き継ぎます。`Accept` が失敗した場合は、同じ `opening` で再試行するか、呼び出し側で閉じます。`rt.Run` の実行中にイベントループが TLS ハンドシェイクを進めます。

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

接続がすでに認証済みの場合は、[`Adopt`](transport.md#adopting-an-established-connection) でサービスに引き継ぎます。

### 複数のクライアントに対応する

この例では `rt.Stop()` でランタイム全体の停止を要求します。コールバックが戻ると `rt.Run` が終了処理を開始します。複数のクライアントに対応するには、ループを止めず、`Accept` を呼ぶ前に毎回 `PrepareOpening` でハンドシェイクを準備します。`Capacity` は、受け付け待ちの枠と接続中の枠の合計に合わせて設定します。

`OnError` に渡される `ConnRef` を使い、ハンドシェイクに失敗した接続ごとにエラーを処理します。ゼロ値の参照は、UDP の入出力を継続できないエラーを示します。[正常終了](transport.md#closing-a-connection-or-the-service)時には、サービスが接続の確立を待っている要求ごとに、その参照とともに `urex.ErrClosed` を通知します。

## バッファが埋まったときの応答の書き込み

ハンドシェイクが完了すると、テレメトリーサーバーは既存の購読を確認する応答を送信できます。`OnEstablished` の `rt.Stop()` を `flight, ok := ref.Flight()` に置き換えます。`ok` が `true` なら、`openReply(flight)` を呼び出して単方向ストリームを開きます。

以下は `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)` の関数本体です。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

クライアントが応答をすべて受け取ったかどうかを判断できるように、サーバーは `"ok"` の 2 バイトの前に、ペイロードの長さをビッグエンディアンの 4 バイト整数で書き込みます。

書き込みの合間に購読期限が切れることがあるため、サーバーは `Service.Append` に 2 つのコールバックを渡します。書き込みを試みるたびに `grant` が `msg.allowed` を確認します。要求の処理が終わると、`done` が受け付けたバイト数の合計と最終的なエラーを記録します。書き込みが成功した場合と、アプリケーションが許可を取り消した場合には、ストリームの書き込み側も閉じます。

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

応答の送信には `openReply` が返すライター `w` を使います。イベントループ上で `msg := &reply{allowed: true}` を作成し、`msg.send(svc, w)` の戻り値でエラーの有無を確認します。

`Append` が `nil` を返すと、要求はキューに入り、以降の再試行はサービスが引き受けます。`done` が呼ばれるまで `data` を変更せずに保持してください。`Append` がエラーを返した場合、要求は呼び出し側に残り、サービスは `done` を呼びません。

### 書き込みを再開するときの許可の確認

[書き込みを試みる](service_write_linux.go)たびに、サービスは [kont](https://pkg.go.dev/code.hybscloud.com/kont) で操作を表現し、[takt](https://pkg.go.dev/code.hybscloud.com/takt) を使って urex を駆動する goroutine 上で実行します。

たとえば、`OpeningConfig.StreamSendBufferSize` を `4` に設定すると、ヘッダーだけでバッファが埋まり、サービス内部の最初の書き込みは `(4, iox.ErrWouldBlock)` を返します。

この戻り値は [iox](https://pkg.go.dev/code.hybscloud.com/iox) の契約に従い、書き込みの進捗とバックプレッシャーを同時に示します。サービスは [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) の残余状態に、受け付けたバイト数の合計を記録します。この合計から**書き込みの再開位置**が決まります。QUIC がヘッダーを再送しても、次の書き込みは `data[4:]` から始まります。

確認応答（ACK）を受け取ると、バッファに残り 2 バイト分の空きができることがあります。**書き込みを続けてよいかどうか**は、その時点の購読の状態で決まります。サービスは再試行の前に毎回、同じイベントループ上で [`cove.Req`](https://pkg.go.dev/code.hybscloud.com/cove#Req) 型の述語 `grant` を呼び出します。

| ヘッダーを書き込んだ後の状況 | 完了時のコールバック | ローカルで受け付けたデータ |
| --- | --- | --- |
| 購読が有効なうちに ACK でバッファに空きができる。 | `done(6, nil)` | ヘッダーと `"ok"` |
| 次の書き込みの前に購読期限が切れる。 | `done(4, zqic.ErrAppendDenied)` | ヘッダーのみ |

購読期限が切れたら、イベントループ上で `msg.allowed` を `false` に変更し、`svc.Wake()` の戻り値を確認します。呼び出しが成功すると、ソケットがアイドル状態でも、次にイベントループが処理を進める際に、保留中のすべての書き込み要求について許可が再確認されます。

購読期限の扱いを変更したら、ヘッダーを書き込んだ後に `msg.allowed` の値を変えて両方のケースを試し、`done` に渡される引数を上の表と照合します。

どちらの場合も、`w.CloseWrite()` はオフセット `n` での FIN の送信を要求します。このオフセットは `done` に渡される累計バイト数と一致します。次の応答を新しいストリームで送ることで、そのバイト列が未完のメッセージの続きとして読まれるのを防ぎます。

## 長さを先頭に付けたメッセージを読む

サーバーで `done(6, nil)` が呼ばれた後でも、クライアントのアプリケーションはまだ 1 バイトも読み取っていない可能性があります。QUIC はストリーム内のバイトを順番に渡すため、クライアントは先頭の長さフィールドを読んでからペイロードをデコードできます。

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

`Readable(4)` が `iox.ErrWouldBlock` を返したら、イベントループに制御を戻します。ヘッダーがそろうかストリームが終了したら、`OnReadable` で `readLength` を再度呼び出します。待つだけでは受信枠は増えません。ストリームと接続の両方に少なくとも 4 バイト分の受信枠が必要です。

たとえば、ヘッダーの先頭 3 バイトだけでストリームが終了すると、`readLength` はその 3 バイトを消費せずに `io.EOF` を返します。`Peek` で残りのバイトを確認し、`Consume(3)` で解放して、不完全なメッセージを破棄します。

ヘッダーを読み終えたら、ペイロードの残りバイト数（この例では `2` バイト）をストリームごとに記録します。すでにペイロードが届いている場合があるので、すぐに `Peek` を呼びます。借用した読み取り専用スライスから現在のメッセージに属する部分だけをデコードまたはコピーし、`Consume(n)` で処理したバイトを解放します。

[ストリームが終了するまで読み続けます](transport.md#receive-grants-and-stream-retirement)。`iox.ErrWouldBlock` が返ったら、残りのバイト数を保存し、`OnReadable` で読み取りを再開します。ペイロードがそろう前に `io.EOF` が返ったら、不完全なメッセージを破棄します。

クライアントで [sess](https://pkg.go.dev/code.hybscloud.com/sess) を使う場合、応答 1 件が 1 回の[受信操作](agents/host/retries.md#deliver-a-typed-result)に対応します。アプリケーションが値全体をデコードするまで受信操作を保留し、`"ok"` を渡して一度だけ再開します。途中でストリームが終了した場合は、保留中の操作を破棄し、次のストリームで新たに受信を開始します。

### クライアントが応答から判断できること

ストリームのデータがすべて届く前に、クライアントが FIN を受信することがあります。4 バイトのヘッダーを読み終えて FIN を受信し、ペイロードの 2 バイトはまだどちらも届いていないとします。最終オフセットから、応答が途中で途切れたのか、未着のデータがあるのかを判断できます。

| `r.FinalSize()` | `r.Peek()` が返すエラー | クライアントの処理 |
| --- | --- | --- |
| `(4, true)` | `io.EOF` | ヘッダーだけでストリームが終了したため、不完全な応答を破棄します。 |
| `(6, true)` | `iox.ErrWouldBlock` | 2 バイトが未着です。`OnReadable` で読み取りを再開します。 |

`"ok"` をデコードすると、クライアントには、サーバーが購読を確認したことがわかります。その時点ですでに購読期限が切れている可能性もあります。利用時点で購読が有効かどうかをクライアントが確認する必要がある場合は、応答に有効期限を含め、時計のずれをどう扱うかをプロトコルで定めます。

## 同時に開けるストリーム数を制限する

この例では、サーバーが応答ごとに新しい単方向ストリームを開きます。受け付けるストリーム数の上限はクライアントが決めるため、サーバーは次のストリームを開くまで待たなければならない場合があります。

### 送信側でストリームを開く

`OpenUniStream` が `zqic.ErrStreamLimit` を返したら、[`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream) を呼びます。戻り値が `nil` ならすぐに再試行します。`iox.ErrWouldBlock` なら、相手が上限を引き上げたときに `wake` 内で再試行します。待機中にストリーム ID は予約されません。

### 受信側でストリーム数を制限する

たとえば、クライアントが単方向ストリームを一度に 1 本だけ受け付けるように設定できます。まず、`p := zqic.DefaultTransportParams()` でパラメーターを初期化します。`InitialMaxStreamsUni` はゼロのままにし、ヘッダーを受信できるよう `InitialMaxStreamDataUni` と `InitialMaxData` をそれぞれ 4 バイト以上に設定します。`OpeningConfig.Params` に `&p` を渡します。

次に、`OnEstablished` で [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) を呼びます。FIN の後も最後の 1 バイトを保持している間は、相手は次のストリームを開けません。ウィンドウを縮小しても、すでに相手に与えた枠は有効です。

## DATAGRAM を送る

サーバーは新たなストリームを開かずに、同じ接続で測定値をリアルタイムに送信できます。最新の測定値だけが必要なら、サンプルごとに QUIC DATAGRAM を 1 つ使います。DATAGRAM はメッセージの境界を保つため、アプリケーション側で長さを先頭に付ける必要はありません。QUIC は失われた DATAGRAM を再送しません。

- 受信するには、`OpeningConfig.Params` の `MaxDatagramFrameSize` に正の値を設定します。`Params` を指定すると接続開始時の既定値が置き換わるため、ストリーム数とバイト数の上限も設定してください。
- 送信前に `limit, ok := flight.MaxDatagramPayload()` を実行します。`ok` が `true` で `len(data) <= limit` なら、`flight.QueueDatagram(data)` を呼びます。成功時点でキューにデータがコピーされているので、バッファをすぐに再利用できます。

## 送信が一時的に止まったときの再試行

ストリームへの書き込みや DATAGRAM の送信で `iox.ErrWouldBlock` が返ったら、まずどこまでデータが受け付けられたかを確認します。たとえば、`w.Write(data)` が `(4, iox.ErrWouldBlock)` を返した場合、呼び出し側はバッファの先頭 4 バイトを再利用できます。残りの `data[4:]` は `OnWritable` で書き込むために保持します。

| 呼び出し | 送信側の処理結果 | 再試行の方法 |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | ライターが先頭の `n` バイトをコピーしました。 | 設定した `OnWritable` コールバックで `data[n:]` だけを書き込みます。 |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | ライターが使用中かキューが満杯で、要求はキューに入っていません。 | `w` が使用中なら、前の要求の `done` で要求全体をキューに入れ直します。サービスのキューが満杯なら、別の要求が完了して空きができた時点で再試行します。 |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | キューが満杯で、1 バイトもコピーされていません。空きができてもコールバックは呼ばれません。 | 次のサンプルに切り替えるか、タイマーや別のアプリケーションイベントをきっかけに、イベントループ上で元のサンプル全体を再度キューに入れます。 |

`OnWritable` を要求するのは、空き不足で `Write` または `Writable` が待ちに入ったときだけです。`Append` が要求を受け付けるとサービスが再試行を引き受け、既存の待機はそのまま残ります。詳しくは[操作ごとの再試行の担当](agents/host/retries.md)を参照してください。

## 実行例とテスト

以上の動作を確認するには、リポジトリのルートで次のコマンドを実行します。[Go ソースコード索引](agents/source.md)から各操作の実装を参照できます。

1. [ソケットの使用例](example_linux_test.go)と書き込み許可のテストを実行します。`TestServiceFramedAppend` は、相手が最初のストリームでヘッダーだけを受け取り、次のストリームで完全な応答を受け取ることを確認します。
2. IPv4 と IPv6 での [TLS 相互認証、ストリーム、DATAGRAM](service_opening_linux_test.go) を検証します。
3. ソケットがアイドル状態のときと、読み手が最後の 1 バイトを保持しているときの[ストリーム数の制御](service_linux_test.go)を確認します。
4. 終了時と送信要求を投入できないときの動作を確認します。`TestServiceRuntimeStopAfterAppend` では、送信側が 4 バイトを受け付けた直後に完了コールバックでランタイムを停止します。相手には 1 バイトも届きません。

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(GuardedAppend|FramedAppend|AppendWritable))$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[検証](agents/verification.md) · [ベンチマーク](agents/verification.md#hosted-benchmarks) · [パケット保護](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
