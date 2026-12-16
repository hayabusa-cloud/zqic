# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

`zqic` implémente QUIC v1 pour les clients et les serveurs écrits en Go. Sous Linux, le service s’appuie sur [urex](https://pkg.go.dev/code.hybscloud.com/urex), qui utilise `io_uring` pour envoyer et recevoir les paquets UDP.

L’API facilite le **raisonnement local**. Chaque opération d’envoi précise combien d’octets elle accepte, quand l’appelant peut réutiliser le tampon et qui se charge des nouvelles tentatives. Grâce à ces garanties et à un protocole applicatif commun, les développeurs et les [agents IA de programmation](AGENTS.md) peuvent implémenter et vérifier chaque extrémité de la connexion séparément.

Un serveur de télémétrie peut, par exemple, confirmer un abonnement sur un flux fiable et transmettre les relevés en temps réel sur la même connexion à l’aide de DATAGRAM, sans garantie de livraison. Si l’abonnement expire pendant l’échange, le serveur peut interrompre l’écriture de la réponse. Les octets déjà écrits peuvent encore parvenir au client.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Utilisez Go 1.27 ou une version ultérieure. Le service nécessite Linux 6.18 ou une version ultérieure avec `io_uring` activé sur amd64, arm64, riscv64 ou loong64. La compilation par défaut pour arm64 nécessite FEAT_LSE2. Prévoyez 64 Mio de mémoire verrouillable pour l’anneau par défaut.

## Exécuter un serveur avec urex

Une instance de `Service` partage un socket UDP entre plusieurs connexions. Une seule goroutine exécute la boucle d’événements d’urex et gère les négociations TLS 1.3, les échanges de paquets, les échéances et les fonctions de rappel. Appelez toutes les méthodes du service, y compris `Wake`, depuis cette goroutine. Si une fonction de rappel se bloque, toutes les connexions de la boucle prennent du retard.

Le serveur ci-dessous accepte une connexion sur `127.0.0.1:4433`, affiche le protocole applicatif négocié et s’arrête. Les deux blocs de code forment le corps de `func serve(ctx context.Context, cert tls.Certificate) error`. Fournissez un certificat ECDSA ou Ed25519 accompagné de sa clé privée.

### Lier le socket UDP

Enregistrez `svc.Middleware()` une seule fois lors de la création de l’environnement d’exécution. Liez le socket à l’adresse locale avec [sock](https://pkg.go.dev/code.hybscloud.com/sock) et passez son descripteur à `BindFD`. Si l’appel réussit, le service prend en charge le socket et le ferme à l’arrêt.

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

### Accepter une connexion

Préparez la négociation TLS et passez `opening` à `Accept`. Si l’appel réussit, le service réserve une place pour la connexion et prend en charge `opening`. En cas d’échec, vous pouvez réessayer ou fermer la ressource. La boucle d’événements pilote la négociation pendant l’exécution de `rt.Run`.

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

Côté client, utilisez `ClientRole` avec `Dial`. Configurez le nom du serveur et un ensemble de certificats racines de confiance, puis ajoutez `example/1` à la liste ALPN. Si la négociation aboutit, le serveur affiche `example/1`. Si le client propose uniquement `different/1`, `OnError` interrompt la boucle et `serve` renvoie l’erreur TLS.

Pour reprendre une connexion déjà authentifiée, utilisez `Adopt`. [Configuration du client et du serveur](transport.md#running-on-urex)

### Servir plusieurs clients

Dans cet exemple, `rt.Stop()` demande l’arrêt de tout l’environnement d’exécution. Dès que la fonction de rappel rend la main, `rt.Run` lance la procédure d’arrêt. Pour servir plusieurs clients, laissez tourner la boucle et appelez `PrepareOpening` avant chaque appel à `Accept`. Pour fixer `Capacity`, comptez à la fois les demandes d’acceptation en attente et les connexions actives.

Utilisez la référence `ConnRef` transmise à `OnError` pour traiter chaque échec de négociation séparément. Une référence de valeur zéro indique une erreur irrécupérable du service UDP. Lors d’un arrêt normal, le service signale `urex.ErrClosed` pour chaque ouverture en attente, avec la référence correspondante. [Fermeture d’une connexion ou du service](transport.md#closing-a-connection-or-the-service)

## Écrire une réponse quand le tampon se remplit

Pour confirmer un abonnement existant dès la fin de la négociation, remplacez `rt.Stop()` par `flight, ok := ref.Flight()` dans `OnEstablished`. Si `ok` vaut `true`, ouvrez un nouveau flux unidirectionnel. Le bloc suivant contient le corps de la fonction `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

La réponse commence par un champ de longueur de quatre octets en ordre réseau, suivi des deux octets de `"ok"`. Dans la boucle d’événements, créez `msg := &reply{allowed: true}` et appelez `msg.send(svc, w)` avec l’objet d’écriture `w` renvoyé par `openReply`.

Passez deux fonctions de rappel à `Service.Append`. Avant chaque tentative d’écriture, `grant` consulte `msg.allowed` pour vérifier que l’abonnement est toujours actif. À la fin du traitement, `done` enregistre le résultat et ferme le flux en écriture si l’opération aboutit ou si l’autorisation est refusée.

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

Si `Append` renvoie `nil`, le service a mis la demande en file d’attente et se charge des nouvelles tentatives. Conservez `data` sans modification jusqu’à l’appel de `done`. Si `Append` renvoie une erreur, vous gardez la demande et le service n’appellera jamais `done` pour celle-ci.

### Reprise d’une écriture soumise à autorisation

Le [service](service_write_linux.go) représente chaque tentative d’écriture par une opération [kont](https://pkg.go.dev/code.hybscloud.com/kont). Lorsque `OpeningConfig.StreamSendBufferSize` vaut `4`, la première écriture interne remplit le tampon avec l’en-tête et renvoie `(4, iox.ErrWouldBlock)`. Conformément au contrat d’[iox](https://pkg.go.dev/code.hybscloud.com/iox), le service comptabilise les quatre octets avant d’attendre qu’une place se libère.

Le service conserve le nombre total d’octets acceptés dans un état résiduel de [tempo](https://pkg.go.dev/code.hybscloud.com/tempo). Ce total détermine où reprendre l’écriture. Même si QUIC retransmet l’en-tête, l’écriture suivante reprend à `data[4:]`.

Un accusé de réception (ACK) peut libérer de la place dans le tampon. L’application décide si le service peut écrire `"ok"`. Le service évalue `grant` à l’aide de [cove](https://pkg.go.dev/code.hybscloud.com/cove) dans la boucle d’événements qui effectue l’écriture.

| Événement après l’écriture de l’en-tête | Appel à la fin de l’opération | Données acceptées localement |
| --- | --- | --- |
| Un ACK libère de la place alors que l’abonnement est toujours actif. | `done(6, nil)` | En-tête et `"ok"` |
| L’abonnement expire. Dans la boucle d’événements, l’application affecte `false` à `msg.allowed` et appelle `svc.Wake()`. | `done(4, zqic.ErrAppendDenied)` | En-tête seul |

Si vous modifiez la règle d’expiration, essayez les deux valeurs de `msg.allowed` après l’écriture de l’en-tête et vérifiez `n` et `err` dans `done`. Le nombre `n` correspond au total des octets acceptés pour cette réponse au fil des tentatives.

Ici, `w.CloseWrite()` fixe la position finale à `n`. Le retrait de l’autorisation ne peut pas annuler l’écriture de l’en-tête. Envoyez la réponse suivante sur un nouveau flux pour éviter que ses octets ne complètent le message abandonné.

## Lire un message précédé de sa longueur

`done(6, nil)` peut s’exécuter avant que le client ait reçu le contenu du message. QUIC conserve l’ordre des octets au sein de chaque flux. Le client utilise le préfixe de longueur pour déterminer quand la réponse est complète.

Dans `OpeningConfig.OnReadable`, passez le lecteur à `func readLength(r zqic.StreamReader) (uint32, error)`. En cas de succès, la fonction consomme exactement quatre octets, même si l’en-tête se répartit entre les deux segments renvoyés par `Peek`.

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

Poursuivez la lecture jusqu’à la fin du flux. Si une lecture renvoie `iox.ErrWouldBlock`, conservez le nombre d’octets restants et reprenez la lecture dans `OnReadable`.

Si `io.EOF` survient avant la fin du message, consommez les octets restants et écartez le message incomplet. [Lecture d’un flux](transport.md#receive-grants-and-stream-retirement)

Si vous utilisez [sess](https://pkg.go.dev/code.hybscloud.com/sess) pour décrire le rôle du destinataire, laissez l’[opération de réception](transport.md#guarded-stream-writes) en attente pendant le décodage du message. Reprenez-la une seule fois avec la valeur complète `"ok"`. Si le flux se termine juste après l’en-tête, abandonnez cette opération et démarrez-en une autre pour le flux suivant.

### Ce que le client peut déduire de la réponse

Supposons que l’abonnement expire après l’acceptation des six octets par l’émetteur, mais avant leur lecture par le client. Le client reçoit le même `"ok"` que si l’abonnement était encore actif. Si le client doit vérifier la validité de l’abonnement, le protocole applicatif peut inclure l’heure d’expiration et préciser comment tenir compte du décalage entre les horloges.

## Limiter le nombre de flux simultanés

Si chaque réponse utilise un nouveau flux, la limite fixée par le pair détermine à quel moment vous pouvez ouvrir le suivant.

### Flux sortants

Si `OpenUniStream` renvoie `zqic.ErrStreamLimit`, appelez [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si le résultat est `nil`, réessayez immédiatement. Si le résultat est `iox.ErrWouldBlock`, réessayez dans `wake` lorsque le pair augmente la limite. L’attente ne réserve aucun identifiant de flux.

### Flux entrants

Pour n’accepter qu’un flux unidirectionnel à la fois, commencez par `p := zqic.DefaultTransportParams()`. Laissez `InitialMaxStreamsUni` à zéro et accordez au moins quatre octets de crédit dans `InitialMaxStreamDataUni` et `InitialMaxData` pour recevoir l’en-tête. Passez `&p` dans `OpeningConfig.Params`.

Dans `OnEstablished`, appelez [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams). Conserver le dernier octet après FIN retarde l’ouverture du flux suivant. Réduire la fenêtre préserve le crédit déjà accordé.

## Envoyer un DATAGRAM

Si seule la dernière mesure compte, envoyez chaque échantillon dans un seul DATAGRAM QUIC. Chaque DATAGRAM préserve les limites du message sans qu’il soit nécessaire d’ouvrir un flux ou d’ajouter un préfixe de longueur dans l’application. QUIC ne retransmet pas les DATAGRAM perdus.

- Pour en recevoir, donnez une valeur positive à `MaxDatagramFrameSize` dans `OpeningConfig.Params`. Si vous indiquez `Params`, ces paramètres remplacent les valeurs par défaut à l’ouverture de la connexion. Fixez donc aussi les limites de flux et d’octets.
- Avant l’envoi, exécutez `limit, ok := flight.MaxDatagramPayload()`. Si `ok` vaut `true` et que `len(data) <= limit`, appelez `flight.QueueDatagram(data)`. En cas de succès, la file contient une copie des données et vous pouvez réutiliser le tampon immédiatement.

## Reprendre un envoi bloqué

Lorsqu’un envoi renvoie `iox.ErrWouldBlock`, tenez d’abord compte des octets déjà acceptés. Par exemple, si `w.Write(data)` renvoie `(4, iox.ErrWouldBlock)`, reprenez l’écriture avec `data[4:]` dans `OnWritable`.

| Appel | Résultat local | Étape suivante |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | Le flux a accepté `n` octets. | Écrivez uniquement les octets restants, `data[n:]`, dans la fonction de rappel `OnWritable` configurée. |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | Une écriture était déjà en cours ou la file était pleine. La demande n’a pas été mise en file. | Dès qu’une place se libère, soumettez à nouveau la demande entière sur le même `w`. |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | La file était pleine. Aucun octet n’a été copié. | Dès qu’une place se libère, soumettez à nouveau l’échantillon complet ou envoyez-en un plus récent. |

## Exécuter les exemples et les tests

Exécutez ces vérifications depuis la racine du dépôt. L’[index du code Go](agents/source.md) relie chaque opération à son implémentation.

1. Lancez l’[exemple de socket](example_linux_test.go) et les tests d’écriture soumise à autorisation. `TestServiceFramedAppend` vérifie que le destinataire reçoit uniquement l’en-tête sur le premier flux et la réponse complète sur le suivant.
2. Vérifiez [l’authentification TLS mutuelle, les flux et les DATAGRAM](service_opening_linux_test.go) sur IPv4 et IPv6.
3. Vérifiez le [crédit d’ouverture de flux](service_linux_test.go) lorsque le socket est inactif et lorsque le lecteur conserve le dernier octet.
4. Vérifiez l’arrêt et les limites de la file de soumission. Dans `TestServiceRuntimeStopAfterAppend`, la fonction de rappel arrête l’environnement d’exécution dès que le flux a accepté quatre octets. Le destinataire ne reçoit aucun octet.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Vérification](agents/verification.md) · [Mesures de performance](agents/verification.md#hosted-benchmarks) · [Protection des paquets](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
