# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

`zqic` exécute des clients et des serveurs QUIC v1 dans la boucle d’événements d’[urex](https://pkg.go.dev/code.hybscloud.com/urex). Une seule goroutine gère TLS 1.3, l’envoi et la réception des paquets ainsi que les échéances de plusieurs connexions sur un même socket UDP. Utilisez un flux fiable pour une requête et sa réponse. Sur la même connexion, vous pouvez envoyer la position d’un joueur dans un DATAGRAM QUIC si la prochaine mise à jour peut remplacer la précédente.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Utilisez Go 1.27 ou une version ultérieure. Le service urex fonctionne sous Linux 6.18 ou ultérieur avec io_uring activé sur amd64, arm64, riscv64 et loong64. La compilation par défaut pour arm64 nécessite FEAT_LSE2. Prévoyez 64 Mio de mémoire verrouillable pour l’anneau par défaut.

## Accepter une connexion avec urex

Ce serveur écoute sur `127.0.0.1:4433`, affiche le protocole applicatif négocié et s’arrête. Les deux blocs suivants forment le corps de `func serve(ctx context.Context, cert tls.Certificate) error`. Passez un certificat ECDSA ou Ed25519 accompagné de sa clé privée.

Montez `svc.Middleware()` une seule fois et liez un socket UDP à l’adresse locale avec [sock](https://pkg.go.dev/code.hybscloud.com/sock). Si `BindFD` réussit, le service prend en charge le socket jusqu’à la fin de la procédure d’arrêt. Appelez toutes les méthodes du service, y compris `Wake`, depuis la goroutine qui pilote urex.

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

Préparez la négociation avant de démarrer la boucle. Si `Accept` réussit, le service prend en charge les ressources préparées et réserve une place pour la connexion. `rt.Run` fait progresser la négociation.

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

Configurez le client avec le nom du serveur et un ensemble de certificats racines de confiance, puis ajoutez `example/1` à sa liste ALPN. Si la négociation aboutit, le serveur affiche `example/1`. Si le client propose uniquement `different/1`, `OnError` annule l’exécution et `serve` renvoie l’erreur TLS.

Pour servir plusieurs clients, laissez tourner la boucle et appelez `Accept` avec une nouvelle préparation pour chacun. La limite `Capacity` s’applique à l’ensemble des acceptations en attente et des connexions actives. Le `ConnRef` transmis à `OnError` permet de traiter les erreurs de chaque connexion séparément. Une référence de valeur zéro signale une erreur définitive du service d’E/S UDP. Les clients utilisent `ClientRole` et `Dial`. Pour reprendre une connexion déjà authentifiée, utilisez `Adopt`. [Configuration du client et du serveur](transport.md#running-on-urex)

## Écrire une réponse quand le tampon se remplit

Dans l’exemple de serveur ci-dessus, nommez `ref` le premier paramètre de `OnEstablished` et remplacez `rt.Stop()` par `flight, ok := ref.Flight()`. Si `ok` vaut `true`, appelez cette fonction dans la boucle d’événements pour ouvrir un flux unidirectionnel de réponse. Elle renvoie `(zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Utilisez l’objet `w` pour envoyer `"ok"` précédé de sa longueur codée sur quatre octets en ordre réseau. Seule la boucle d’événements gère l’état de l’application `session`. Initialisez `session.mayReply` à `true`. Le service vérifie sa valeur avant chaque tentative d’écriture.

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

Si `Append` renvoie `nil`, conservez les octets intacts jusqu’à l’appel de `done`. Si `OpeningConfig.StreamSendBufferSize` vaut `4`, l’en-tête remplit à lui seul le tampon initialement vide.

- Si l’autorisation reste valable, un accusé de réception (ACK) libère de la place pour `"ok"` et le service appelle `done(6, nil)`.
- Pour retirer l’autorisation pendant que le contenu attend une place dans le tampon, donnez à `session.mayReply` la valeur `false` et appelez `svc.Wake()` depuis la boucle d’événements. Le service appelle `done(4, zqic.ErrAppendDenied)`. Le destinataire peut encore recevoir l’en-tête.

`n` compte les octets acceptés localement, en-tête compris. Dans les deux cas, `w.CloseWrite()` marque la fin du flux à cette position. Envoyez la réponse suivante sur un nouveau flux pour éviter que ses octets ne complètent un message abandonné.

Si une écriture est déjà en cours sur ce flux ou si la file est pleine, `Append` renvoie `iox.ErrWouldBlock` sans appeler `done`. Dès qu’une place se libère, soumettez de nouveau la demande entière sur le même `w`. Si `w.Write(data)` renvoie `n, iox.ErrWouldBlock`, reprenez uniquement avec `data[n:]`. [Écritures soumises à autorisation](transport.md#guarded-stream-writes) · [Reprendre une écriture avec iox](transport.md#resuming-a-write-with-iox)

## Lire un message précédé de sa longueur

QUIC livre les octets dans l’ordre au sein de chaque flux. Dans `OpeningConfig.OnReadable`, passez le lecteur à `func readLength(r zqic.StreamReader) (uint32, error)`. Si les quatre octets de l’en-tête se répartissent entre la fin et le début du tampon circulaire de réception, la fonction reconstitue l’en-tête à partir des deux segments renvoyés par `Peek`.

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

Si `Readable(4)` renvoie `iox.ErrWouldBlock`, rendez la main à la boucle. Réessayez dans `OnReadable` dès que l’en-tête est complet ou que le flux prend fin. L’attente n’accorde aucun crédit. Le flux et la connexion doivent chacun disposer d’assez de crédit pour les quatre octets.

Mémorisez la longueur du contenu (`2` ici) et appelez aussitôt `Peek`. Les données peuvent déjà être disponibles. Décodez ou copiez chaque fragment à partir des segments empruntés en lecture seule, puis libérez les octets traités avec `Consume(n)`. Continuez jusqu’à obtenir `iox.ErrWouldBlock` ou atteindre la fin du flux. Si `io.EOF` survient avant la fin de l’en-tête ou du contenu, consommez les octets restants et écartez le message. [Lecture d’un flux](transport.md#receive-grants-and-stream-retirement)

## Limiter le nombre de flux simultanés

- Si `OpenUniStream` renvoie `zqic.ErrStreamLimit`, appelez [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si le résultat est `nil`, réessayez immédiatement. Si le résultat est `iox.ErrWouldBlock`, réessayez dans `wake` lorsque le pair augmente la limite.
- Pour n’accepter qu’un flux unidirectionnel entrant à la fois, commencez par `p := zqic.DefaultTransportParams()`. Laissez `InitialMaxStreamsUni` à zéro et accordez assez de crédit pour l’en-tête dans `InitialMaxStreamDataUni` et `InitialMaxData`. Passez `&p` dans `OpeningConfig.Params`, puis appelez [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) dans `OnEstablished`. Conserver le dernier octet après FIN retarde l’ouverture du flux suivant. Réduire la fenêtre préserve le crédit déjà accordé.

## Envoyer un DATAGRAM

Chaque DATAGRAM transporte un message et peut se perdre en chemin. Pour en recevoir, donnez une valeur positive à `MaxDatagramFrameSize` dans `OpeningConfig.Params`. Lorsque vous fournissez `Params`, vous remplacez les paramètres de transport par défaut. Fixez donc aussi les limites de flux et d’octets. Avant l’envoi, vérifiez la taille maximale et la disponibilité avec `limit, ok := flight.MaxDatagramPayload()`. Si `flight.QueueDatagram(data)` réussit, le service a déjà copié la charge utile et vous pouvez réutiliser le tampon immédiatement. [Limites des DATAGRAM et résultats de mise en file](transport.md#unreliable-datagrams)

## Exécuter les exemples et les tests

Depuis la racine du dépôt, exécutez l’[exemple de socket](example_linux_test.go) et les tests d’écriture soumise à autorisation. `TestServiceFramedAppend` vérifie que le destinataire reçoit uniquement l’en-tête sur le premier flux et le message complet sur le suivant. La deuxième commande vérifie [l’authentification TLS mutuelle, les flux et les DATAGRAM](service_opening_linux_test.go) sur IPv4 et IPv6. La dernière vérifie le [crédit d’ouverture de flux](service_linux_test.go) lorsque le socket est inactif et lorsque le lecteur conserve le dernier octet.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
```

[Vérification](agents/verification.md) · [Mesures de performance](agents/verification.md#hosted-benchmarks) · [Protection des paquets](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
