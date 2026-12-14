# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | **日本語** | [Français](README.fr.md)

`zqic` は `urex` のイベントループ上で QUIC クライアントとサーバーを動かします。Linux の io_uring を使い、1 つの UDP ソケットで複数の接続を扱えます。要求と応答には信頼性のあるストリームを、次の更新で置き換えられる位置情報には QUIC DATAGRAM を使えます。[urex ランタイム](https://pkg.go.dev/code.hybscloud.com/urex)

## urex で QUIC サーバーを動かす

次の 2 つのコードを順につなげると `func serve(ctx context.Context, serverTLS *tls.Config) error` の本体になります。`serverTLS` に静的な ECDSA または Ed25519 証明書を設定し、`NextProtos` に `[]string{"example/1"}` を指定します。まず、サービスをランタイムに組み込み、`code.hybscloud.com/sock` でループバックアドレスにソケットをバインドします。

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

`BindFD` が成功すると、ランタイムが終了するまでサービスがソケットを所有します。イベントループに入る前に `PrepareOpening` を呼びます。`Accept` は次のクライアントのために接続枠を 1 つ確保し、`rt.Run` が TLS ハンドシェイクを進めます。

```go
var protocol string
opening, err := zqic.PrepareOpening(zqic.OpeningConfig{
	Role: zqic.ServerRole,
	TLS:  serverTLS,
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

クライアントにサーバー証明書の認証局と証明書に合ったサーバー名を設定し、ALPN の候補に `example/1` を加えて `127.0.0.1:4433` に接続します。ハンドシェイクが成功すると、サーバーは `example/1` と表示して終了します。クライアントが `different/1` だけを提示した場合、`OnError` が実行コンテキストをキャンセルし、`serve` が TLS エラーを返します。

複数の接続を扱うサーバーでは、1 つの接続の確立に失敗しても他の接続の処理を続けられます。`OnError` が受け取る `ConnRef` で対象の接続を識別します。`Capacity` は同時に扱う接続数に合わせ、新しいクライアントごとに `Accept` を 1 回ずつ準備します。`ConnRef` がゼロ値なら、UDP の入出力を継続できないエラーです。クライアント側では `ClientRole` を指定し、ローカルアドレスと接続先アドレスを `Dial` に渡します。別のコンポーネントで認証済みの接続を引き継ぐには `Adopt` を使います。 [クライアントとサーバーの設定](transport.md#running-on-urex)

## バッファが埋まったときの応答の書き込み

ハンドシェイク後も動作を続けるサーバーでは、`OnEstablished` 内で `flight, ok := ref.Flight()` を呼びます。`ok` が `true` なら、次の関数で応答用の単方向ストリームを開き、そのライターを取得できます。

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

この関数が `zqic.ErrStreamLimit` を返した場合は、[`StreamAvailable`](transport.md#waiting-for-a-stream) を使うと、相手が新たな単方向ストリームの作成を許可した時点で再試行できます。受信側では、[`SetPeerStreamWindow`](transport.md#limiting-incoming-streams) を使って、相手が同時に開けるストリームを 1 本に制限できます。

返されたライターを `w` として保持します。`abcdef` を送るには `session.mayReply` の初期値を `true` にします。イベントループは書き込みを試みるたびにこの値を確認します。

```go
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
}
return svc.Append(w, []byte("abcdef"), grant, done)
```

`Append` が `nil` を返したら、要求はサービスが引き受けています。`done` が呼ばれるまでデータを変更せずに保持します。`OpeningConfig.StreamSendBufferSize` が `4` なら、最初の書き込みでは `abcd` までを受理できます。空きができた時点でも許可が有効なら、`done` は受理したバイト数に `6`、エラーに `nil` を記録します。4 バイトを受理した後でアプリケーションが許可を取り消した場合は、イベントループ上で `svc.Wake()` を呼びます。この場合、`done` には `4` と `zqic.ErrAppendDenied` が渡されます。

この数はローカルで受理されたバイト数です。同じ書き込みハンドルで別の要求を処理中の場合や、書き込みキューが満杯の場合、`Append` はすぐに `iox.ErrWouldBlock` を返します。空きができたら、同じ `w` で要求全体を再試行します。`done` が呼ばれるのは要求が受理された場合だけです。`w.Write` を直接呼んだ場合は、戻り値のバイト数を使って `data[n:]` から再開します。 [許可を確認する書き込み](service_write_linux.go) · [iox による書き込みの再開](transport.md#resuming-a-write-with-iox)

## メッセージを受信する

ストリーム上のバイトは送信順に届きます。`sess` のメッセージをどう区切るかはアプリケーションが決めます。たとえば、各メッセージの先頭にバイト数を付ける方法があります。`StreamReader.Peek` が返すデータは最大 2 つのスライスに分かれます。使う部分をデコードまたはコピーし、そのバイト数だけ `Consume(n)` で読み進めます。メッセージ全体がそろった時点で受信側の処理を再開します。相手が要求を処理したことを確認したい場合は、その応答を待ちます。 [ストリームの読み取り](transport.md#receive-grants-and-stream-retirement)

先頭に長さを付けたメッセージの送信を途中で取りやめる場合は、`w.CloseWrite()` を呼び、次のメッセージを新しいストリームで送ります。同じストリームを使うと、受信側は次のメッセージのバイトを前のメッセージの続きとして読むことがあります。受信側では、FIN の時点でメッセージが未完成なら破棄します。

DATAGRAM は 1 つのメッセージの境界を保ち、ベストエフォートで配送されます。相手が `MaxDatagramFrameSize` を通知したら、`flight.MaxDatagramPayload()` で上限を確認し、`flight.QueueDatagram(data)` で更新を丸ごとキューに入れます。成功するとペイロードはコピーされるので、送信元のバッファはすぐに再利用できます。 [DATAGRAM の上限とキューの戻り値](transport.md#unreliable-datagrams)

## インストールと実行例

このモジュールには Go 1.27 以降が必要です。urex サービスは io_uring を有効にした Linux 6.18 以降で動作します。arm64 の既定ビルドには FEAT_LSE2 が必要です。この例の既定のリングには 64 MiB のメモリをロックできるようにしてください。

```sh
go get code.hybscloud.com/zqic
```

`zqic` のチェックアウトで最初のコマンドを実行すると、ソケットの使用例と、書き込み許可を維持した場合・取り消した場合の両方を確認できます。2 番目のコマンドでは、IPv4 と IPv6 での相互認証、ストリームデータと DATAGRAM の交換に加え、サーバーが ALPN の一致しない接続を拒否した後も同じソケットで次のクライアントを受け入れられることを確認します。 [ソケットの実行例](example_linux_test.go) · [クライアントとサーバーのテスト](service_opening_linux_test.go)

```sh
go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[検証](agents/verification.md) · [ベンチマークの再現](agents/verification.md#hosted-benchmarks) · [パケット保護](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
