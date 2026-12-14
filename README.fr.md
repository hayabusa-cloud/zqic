# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

`zqic` exécute des clients et des serveurs QUIC dans la boucle d’événements de `urex`. Grâce à io_uring sous Linux, un socket UDP peut desservir de nombreuses connexions. Utilisez un flux fiable pour une requête et sa réponse, ou un DATAGRAM QUIC pour une mise à jour de position que la suivante peut remplacer. [Moteur d’exécution urex](https://pkg.go.dev/code.hybscloud.com/urex)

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

Si `BindFD` réussit, le service prend en charge le socket jusqu’à l’arrêt du moteur d’exécution. Appelez `PrepareOpening` avant d’entrer dans la boucle d’événements. `Accept` réserve une place pour le prochain client et `rt.Run` assure la négociation TLS.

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

Connectez un client à `127.0.0.1:4433` avec l’autorité de certification du serveur, le nom de serveur correspondant et `example/1` dans sa liste ALPN. Si la négociation aboutit, le serveur affiche `example/1` et s’arrête. Si le client propose uniquement `different/1`, `OnError` annule le contexte d’exécution et `serve` renvoie l’erreur TLS.

Un serveur partagé peut continuer à traiter les autres connexions après l’échec d’une négociation. Le `ConnRef` transmis à `OnError` identifie la connexion concernée. Dimensionnez `Capacity` pour les connexions simultanées et préparez un appel à `Accept` par nouveau client. Une référence de valeur zéro signale une erreur définitive du service d’E/S UDP. Côté client, utilisez `ClientRole` et appelez `Dial` avec les adresses locale et distante. Pour reprendre une connexion authentifiée séparément, utilisez `Adopt`. [Configuration du client et du serveur](transport.md#running-on-urex)

## Envoyer une réponse quand le tampon se remplit

Si le serveur continue de fonctionner après la négociation, récupérez la connexion avec `flight, ok := ref.Flight()` dans `OnEstablished`. Quand `ok` vaut `true`, cette fonction ouvre un flux unidirectionnel pour la réponse et renvoie l’objet qui permet d’y écrire.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Si la fonction renvoie `zqic.ErrStreamLimit`, utilisez [`StreamAvailable`](transport.md#waiting-for-a-stream) pour réessayer dès que le pair autorise l’ouverture d’un autre flux unidirectionnel. Côté réception, [`SetPeerStreamWindow`](transport.md#limiting-incoming-streams) permet de n’accepter qu’un flux à la fois.

Conservez cet objet dans `w`. Pour envoyer `abcdef`, donnez à `session.mayReply` la valeur initiale `true`. La boucle d’événements vérifie cette autorisation avant chaque tentative d’écriture.

```go
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
}
return svc.Append(w, []byte("abcdef"), grant, done)
```

Si `Append` renvoie `nil`, le service prend en charge la demande. Conservez les octets intacts jusqu’à l’appel de `done`. Avec `OpeningConfig.StreamSendBufferSize` réglé à `4`, la première tentative peut accepter `abcd`. Si l’autorisation est toujours valable quand de la place se libère, `done` enregistre six octets acceptés et une erreur `nil`. Si l’application retire l’autorisation après quatre octets, appelez `svc.Wake()` depuis la boucle d’événements. `done` indique alors `4` et `zqic.ErrAppendDenied`.

Le nombre obtenu est celui des octets acceptés localement. Si une écriture est déjà en cours sur ce flux ou si la file des écritures est pleine, `Append` renvoie immédiatement `iox.ErrWouldBlock`. Dès qu’il y a de la place, soumettez de nouveau la demande entière sur le même `w`. Seules les demandes admises déclenchent `done`. Si vous appelez directement `w.Write`, utilisez le nombre renvoyé et reprenez avec `data[n:]`. [Écriture soumise à autorisation](service_write_linux.go) · [Reprendre une écriture avec iox](transport.md#resuming-a-write-with-iox)

## Recevoir des messages

Un flux transporte des octets dans l’ordre. L’application choisit comment délimiter les messages de `sess`. Elle peut, par exemple, faire précéder chaque message de sa longueur en octets. `StreamReader.Peek` présente les octets disponibles en une ou deux tranches. Décodez ou copiez les octets utilisés, appelez `Consume(n)` pour ce préfixe et reprenez le rôle récepteur une fois le message complet disponible. Si l’application a besoin de savoir que le pair a traité la requête, elle peut attendre sa réponse. [Lecture d’un flux](transport.md#receive-grants-and-stream-retirement)

Si vous abandonnez un message préfixé par sa longueur après en avoir écrit une partie, appelez `w.CloseWrite()` et envoyez le message suivant sur un nouveau flux. Sur le même flux, le destinataire pourrait lire les octets du second message comme faisant partie du premier. À la réception de FIN, écartez tout message incomplet.

Chaque DATAGRAM transporte un message entier et peut se perdre en chemin. Lorsque le pair annonce `MaxDatagramFrameSize`, consultez `flight.MaxDatagramPayload()` et envoyez la mise à jour complète avec `flight.QueueDatagram(data)`. Si l’appel aboutit, la charge utile est copiée et le tampon peut être réutilisé immédiatement. [Limites des DATAGRAM et résultats de mise en file](transport.md#unreliable-datagrams)

## Installation et exemples

Le module requiert Go 1.27 ou ultérieur. Le service urex fonctionne sous Linux 6.18 ou ultérieur avec io_uring activé. La compilation par défaut pour arm64 nécessite FEAT_LSE2. Prévoyez 64 Mio de mémoire verrouillable pour l’anneau par défaut de cet exemple.

```sh
go get code.hybscloud.com/zqic
```

Depuis une copie du dépôt `zqic`, la première commande exécute l’exemple de socket et vérifie les deux issues de l’écriture soumise à autorisation. La seconde vérifie l’authentification mutuelle ainsi que l’échange de données de flux et de DATAGRAM sur IPv4 et IPv6. Elle vérifie aussi qu’un serveur partagé peut refuser le protocole ALPN d’un client, puis accepter le client suivant sur le même socket. [Exemple de socket](example_linux_test.go) · [Tests du client et du serveur](service_opening_linux_test.go)

```sh
go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[Vérification](agents/verification.md) · [Reproduire les mesures](agents/verification.md#hosted-benchmarks) · [Protection des paquets](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
