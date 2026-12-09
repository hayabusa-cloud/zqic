# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://img.shields.io/badge/coverage-CI_artifacts-blue)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

`zqic` gère des connexions QUIC dans la boucle d’événements de `urex`. Un client ou un serveur écrit en Go peut utiliser un même socket UDP pour plusieurs connexions grâce à io_uring sous Linux. Utilisez un flux fiable pour une requête qui attend une réponse, ou un DATAGRAM QUIC pour une mise à jour de position que la suivante peut remplacer. Le client et le serveur importent tous deux `code.hybscloud.com/zqic`.

## Un serveur QUIC avec urex

Les deux blocs suivants forment le corps de `func serve(ctx context.Context, serverTLS *tls.Config) error`. Configurez `serverTLS` avec un certificat statique ECDSA ou Ed25519 et donnez à `NextProtos` la valeur `[]string{"example/1"}`. Commencez par rattacher le service au moteur d’exécution et ouvrir un socket sur l’interface de bouclage avec `code.hybscloud.com/sock`.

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

Une fois `BindFD` réussi, le service possède le socket et le moteur d’exécution le ferme à l’arrêt. Préparez TLS avant d’entrer dans la boucle d’événements, puis appelez `Accept` une fois pour accueillir le prochain client. `PrepareOpening` requiert un compilateur de la pile qui fournit `crypto/tls.QUICConn.PrepareOwner`.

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

Connectez un client à `127.0.0.1:4433` avec l’autorité de certification du serveur, le nom de serveur correspondant et `example/1` dans sa liste ALPN. Si la négociation aboutit, le serveur affiche `example/1` et s’arrête. Si le client propose uniquement `different/1`, `OnError` annule le contexte d’exécution et `serve` renvoie l’erreur TLS.

Un serveur partagé peut continuer à traiter les autres connexions après l’échec d’une négociation. Le `ConnRef` transmis à `OnError` identifie la connexion concernée. Dimensionnez `Capacity` pour les connexions simultanées et préparez un appel à `Accept` par nouveau client. Une référence de valeur zéro signale une erreur définitive du service d’E/S UDP. Côté client, utilisez `ClientRole` et appelez `Dial` avec les adresses locale et distante. Pour reprendre une connexion authentifiée séparément, utilisez `Adopt`. [Configuration du client et du serveur](transport.md#running-on-urex)

## Envoyer une réponse quand le tampon se remplit

Dans `OnEstablished`, utilisez la référence à la connexion pour obtenir `flight, ok := ref.Flight()`. Si `ok` vaut `true`, ouvrez un flux pour la réponse avec `flight.OpenUniStream()`. Le code suivant écrit six octets sur ce flux. L’autorisation de l’application, `session.mayReply`, vaut initialement `true`. La boucle d’événements la consulte à chaque reprise de l’écriture.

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

Si `Append` renvoie `nil`, le service prend en charge la demande. Conservez les octets intacts jusqu’à l’appel de `done`. Avec `OpeningConfig.StreamSendBufferSize` réglé à `4`, la première tentative peut accepter `abcd`. Si l’autorisation est toujours valable quand de la place se libère, `done` enregistre six octets acceptés et une erreur `nil`. Si l’application retire l’autorisation après quatre octets, appelez `svc.Wake()` depuis la boucle d’événements. `done` indique alors `4` et `zqic.ErrAppendDenied`.

Le nombre obtenu est celui des octets acceptés localement. Si une écriture est déjà en cours sur ce flux ou si la file des écritures est pleine, `Append` renvoie immédiatement `iox.ErrWouldBlock`. L’appelant conserve la demande entière et peut réessayer plus tard. Seules les demandes admises déclenchent `done`. Si vous appelez directement `w.Write`, utilisez le nombre renvoyé et reprenez avec `data[n:]`. [Écriture soumise à autorisation](service_write_linux.go) · [Reprendre une écriture avec iox](transport.md#resuming-a-write-with-iox)

## Recevoir des messages

Un flux transporte des octets dans l’ordre. L’application choisit comment délimiter les messages de `sess`. Elle peut, par exemple, faire précéder chaque message de sa longueur en octets. `StreamReader.Peek` présente les octets disponibles en une ou deux tranches. Décodez ou copiez les octets utilisés, appelez `Consume(n)` pour ce préfixe et reprenez le rôle récepteur une fois le message complet disponible. Si l’application a besoin de savoir que le pair a traité la requête, elle peut attendre sa réponse. [Lecture d’un flux](transport.md#receive-grants-and-stream-retirement)

Si vous abandonnez un message préfixé par sa longueur après en avoir écrit une partie, appelez `w.CloseWrite()` et envoyez le message suivant sur un nouveau flux. Sur le même flux, le destinataire pourrait lire les octets du second message comme faisant partie du premier. À la réception de FIN, écartez tout message incomplet.

Chaque DATAGRAM transporte un message entier et peut se perdre en chemin. Lorsque le pair annonce `MaxDatagramFrameSize`, consultez `flight.MaxDatagramPayload()` et envoyez la mise à jour complète avec `flight.QueueDatagram(data)`. Si l’appel aboutit, la charge utile est copiée et le tampon peut être réutilisé immédiatement. [Limites des DATAGRAM et résultats de mise en file](transport.md#unreliable-datagrams)

## Installation et exemples

Le module requiert Go 1.27 ou ultérieur. Exécutez le service `urex` sous Linux 6.18 ou ultérieur avec io_uring activé. Prévoyez 64 Mio de mémoire verrouillable pour l’anneau par défaut utilisé dans cet exemple.

```sh
go get code.hybscloud.com/zqic
```

Depuis une copie du dépôt `zqic`, la première commande exécute l’exemple de socket et vérifie les deux issues de l’écriture soumise à autorisation. La seconde vérifie l’authentification mutuelle ainsi que l’échange de données de flux et de DATAGRAM sur IPv4 et IPv6. Elle vérifie aussi qu’un serveur partagé peut refuser le protocole ALPN d’un client, puis accepter le client suivant sur le même socket. [Exemple de socket](example_linux_test.go) · [Tests du client et du serveur](service_opening_linux_test.go)

```sh
go test -v -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
ZQIC_REQUIRE_OWNER_TLS=1 go test -v -count=1 -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[Vérification](agents/verification.md) · [Protection des paquets](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
