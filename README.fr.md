# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

`zqic` implémente QUIC v1 pour les clients et les serveurs écrits en Go. Utilisez un flux bidirectionnel fiable pour une requête et sa réponse. Sur la même connexion, vous pouvez envoyer la position d’un joueur dans un DATAGRAM lorsque chaque mise à jour remplace la précédente.

Sous Linux, `Service` permet de partager un socket UDP entre plusieurs connexions. Une seule goroutine exécute la boucle d’événements d’[urex](https://pkg.go.dev/code.hybscloud.com/urex). Elle gère les négociations TLS 1.3, l’envoi et la réception des paquets ainsi que les échéances. Elle exécute aussi les fonctions de rappel. Si l’une d’elles se bloque, toutes les connexions de la boucle prennent du retard.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Utilisez Go 1.27 ou une version ultérieure. Le service nécessite Linux 6.18 ou une version ultérieure avec io_uring activé sur amd64, arm64, riscv64 ou loong64. La compilation par défaut pour arm64 nécessite FEAT_LSE2. Prévoyez 64 Mio de mémoire verrouillable pour l’anneau par défaut.

## Accepter une connexion avec urex

Ce serveur accepte une connexion sur `127.0.0.1:4433`, affiche le protocole applicatif négocié et s’arrête. Les deux blocs suivants forment le corps de `func serve(ctx context.Context, cert tls.Certificate) error`. Fournissez un certificat ECDSA ou Ed25519 accompagné de sa clé privée.

Enregistrez `svc.Middleware()` une seule fois. Liez un socket UDP à l’adresse locale avec [sock](https://pkg.go.dev/code.hybscloud.com/sock) et passez son descripteur à `BindFD`. Si l’appel réussit, le service prend en charge le socket et le ferme à l’arrêt. Appelez toutes les méthodes du service, y compris `Wake`, depuis la goroutine qui exécute la boucle d’événements.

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

Préparez la négociation TLS avant de lancer la boucle. Si `Accept` réussit, le service réserve une place pour la connexion et prend en charge `opening`. En cas d’échec, vous pouvez réessayer ou fermer `opening`. La négociation se déroule dans `rt.Run`.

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

Configurez le client avec le nom du serveur et un ensemble de certificats racines de confiance, puis ajoutez `example/1` à sa liste ALPN. Si la négociation aboutit, le serveur affiche `example/1`. Si le client propose uniquement `different/1`, `OnError` interrompt la boucle et `serve` renvoie l’erreur TLS.

Dans cet exemple, `rt.Stop()` demande l’arrêt de tout l’environnement d’exécution. Dès que la fonction de rappel rend la main, `rt.Run` prend en charge l’arrêt. Pour servir plusieurs clients, laissez tourner la boucle et appelez `PrepareOpening` avant chaque appel à `Accept`. Pour fixer `Capacity`, comptez à la fois les demandes d’acceptation en attente et les connexions actives.

Dans `OnError`, utilisez `ConnRef` pour traiter un échec de négociation sans déconnecter les autres clients. Une référence de valeur zéro indique une erreur irrécupérable du service UDP. Lors d’un arrêt normal, le service signale `urex.ErrClosed` pour chaque ouverture en attente, avec la référence correspondante. [Fermeture d’une connexion ou du service](transport.md#closing-a-connection-or-the-service)

Les clients utilisent `ClientRole` avec `Dial`. Pour reprendre une connexion déjà authentifiée, utilisez `Adopt`. [Configuration du client et du serveur](transport.md#running-on-urex)

## Écrire une réponse quand le tampon se remplit

Pour envoyer une réponse, remplacez `rt.Stop()` par `flight, ok := ref.Flight()` dans `OnEstablished`. Si `ok` vaut `true`, ouvrez un flux unidirectionnel avec la fonction `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

La réponse contient un champ de longueur de quatre octets en ordre réseau, suivi de `"ok"`. Dans la boucle d’événements, créez `msg := &reply{allowed: true}` et appelez `msg.send(svc, w)` avec l’objet d’écriture `w` renvoyé par `openReply`. Le service vérifie l’autorisation en appelant `grant` avant chaque tentative d’écriture.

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

Si `Append` renvoie `nil`, le service a placé la demande dans la file d’attente. Conservez `data` sans modification jusqu’à l’appel de `done`. Si `OpeningConfig.StreamSendBufferSize` vaut `4`, l’en-tête remplit à lui seul le tampon d’envoi.

| Après l’écriture de l’en-tête | Appel à la fin de l’opération | Données acceptées localement |
| --- | --- | --- |
| Un accusé de réception (ACK) libère de la place et l’autorisation reste valable. | `done(6, nil)` | En-tête et `"ok"` |
| En attendant de pouvoir écrire le contenu, la boucle affecte `false` à `msg.allowed` et appelle `svc.Wake()`. | `done(4, zqic.ErrAppendDenied)` | En-tête seul |

Dans `done`, `n` indique le nombre d’octets acceptés localement. La fonction de rappel peut signaler la réussite de l’écriture avant que le destinataire ait reçu le contenu du message.

Ici, `w.CloseWrite()` fixe la position finale à `n`. Si vous retirez l’autorisation, le destinataire peut tout de même recevoir l’en-tête. Envoyez la réponse suivante sur un nouveau flux pour éviter que ses octets ne complètent le message abandonné.

La partie à reprendre dépend de l’appel qui a renvoyé `iox.ErrWouldBlock`.

- `Append` a refusé la demande parce qu’une écriture était déjà en cours sur ce flux ou que la file était pleine. Le service n’appellera pas `done` pour cette demande. Dès qu’une place se libère, soumettez de nouveau la demande entière sur le même `w`.
- Si un appel direct à `w.Write(data)` a accepté `n` octets, reprenez l’écriture dans `OnWritable` avec les seuls octets restants, `data[n:]`.

[Écritures soumises à autorisation](transport.md#guarded-stream-writes) · [Reprendre une écriture avec iox](transport.md#resuming-a-write-with-iox)

## Lire un message précédé de sa longueur

QUIC conserve l’ordre des octets au sein de chaque flux. L’application délimite les messages. Dans `OpeningConfig.OnReadable`, passez le lecteur à `func readLength(r zqic.StreamReader) (uint32, error)`. En cas de succès, la fonction consomme exactement quatre octets, même si l’en-tête se répartit entre les deux segments renvoyés par `Peek`.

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

Si `Readable(4)` renvoie `iox.ErrWouldBlock`, rendez la main à la boucle d’événements. Réessayez dans `OnReadable` dès que l’en-tête est complet ou que le flux prend fin. L’attente n’accorde aucun crédit. Le flux et la connexion doivent chacun disposer d’assez de crédit pour les quatre octets.

Pour chaque flux, mémorisez le nombre d’octets du contenu qu’il reste à lire (`2` ici). Appelez aussitôt `Peek`, car les données peuvent déjà être disponibles. Dans les segments empruntés en lecture seule, décodez ou copiez uniquement les octets du message en cours. Libérez les octets traités avec `Consume(n)`.

Poursuivez la lecture jusqu’à la fin du flux ou jusqu’à ce que vous obteniez `iox.ErrWouldBlock`. Si la lecture du contenu se bloque, conservez le nombre d’octets restants et reprenez la lecture dans `OnReadable`.

Si `io.EOF` survient avant la fin de l’en-tête ou du contenu, consommez les octets restants et écartez le message. C’est ainsi que le destinataire traite la réponse réduite à son en-tête dans l’exemple précédent. [Lecture d’un flux](transport.md#receive-grants-and-stream-retirement)

## Limiter le nombre de flux simultanés

### Flux sortants

Si `OpenUniStream` renvoie `zqic.ErrStreamLimit`, appelez [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si le résultat est `nil`, réessayez immédiatement. Si le résultat est `iox.ErrWouldBlock`, réessayez dans `wake` lorsque le pair augmente la limite. L’attente ne réserve aucun identifiant de flux.

### Flux entrants

Pour n’accepter qu’un flux unidirectionnel à la fois, commencez par `p := zqic.DefaultTransportParams()`. Laissez `InitialMaxStreamsUni` à zéro et accordez au moins quatre octets de crédit dans `InitialMaxStreamDataUni` et `InitialMaxData` pour recevoir l’en-tête. Passez `&p` dans `OpeningConfig.Params`.

Dans `OnEstablished`, appelez [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams). Conserver le dernier octet après FIN retarde l’ouverture du flux suivant. Réduire la fenêtre préserve le crédit déjà accordé.

## Envoyer un DATAGRAM

Chaque DATAGRAM QUIC transporte un message. QUIC ne retransmet pas les DATAGRAM perdus.

- Pour en recevoir, donnez une valeur positive à `MaxDatagramFrameSize` dans `OpeningConfig.Params`. Si vous indiquez `Params`, ces paramètres remplacent les valeurs par défaut à l’ouverture de la connexion. Fixez donc aussi les limites de flux et d’octets.
- Avant l’envoi, exécutez `limit, ok := flight.MaxDatagramPayload()`. Si `ok` vaut `true` et que `len(data) <= limit`, appelez `flight.QueueDatagram(data)`. En cas de succès, la file contient une copie des données et vous pouvez réutiliser le tampon immédiatement.

[Limites des DATAGRAM et résultats de mise en file](transport.md#unreliable-datagrams)

## Exécuter les exemples et les tests

Exécutez ces commandes depuis la racine du dépôt.

1. Lancez l’[exemple de socket](example_linux_test.go) et les tests d’écriture soumise à autorisation. `TestServiceFramedAppend` vérifie que le destinataire reçoit uniquement l’en-tête sur le premier flux et la réponse complète sur le suivant.
2. Vérifiez [l’authentification TLS mutuelle, les flux et les DATAGRAM](service_opening_linux_test.go) sur IPv4 et IPv6.
3. Vérifiez le [crédit d’ouverture de flux](service_linux_test.go) lorsque le socket est inactif et lorsque le lecteur conserve le dernier octet.
4. Vérifiez l’arrêt et les limites de la file de soumission. Dans `TestServiceRuntimeStopAfterAppend`, le flux accepte quatre octets et la fonction de rappel de fin d’écriture arrête l’environnement d’exécution. Le destinataire ne reçoit aucun octet.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Vérification](agents/verification.md) · [Mesures de performance](agents/verification.md#hosted-benchmarks) · [Protection des paquets](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
