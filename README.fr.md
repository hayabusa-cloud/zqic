# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

QUIC v1 en Go avec [urex](https://pkg.go.dev/code.hybscloud.com/urex) et `io_uring` sous Linux.

## Présentation

`zqic` implémente le transport QUIC v1 pour les clients et les serveurs écrits en Go. Une même connexion peut transporter des flux d’octets fiables et des trames DATAGRAM QUIC sans garantie de livraison. Sous Linux, la boucle d’événements d’urex gère la négociation TLS, les entrées-sorties UDP et les délais du protocole.

Par exemple, un serveur de télémétrie peut confirmer un abonnement sur un flux et envoyer chaque mesure en temps réel dans un DATAGRAM. Si l’abonnement expire en cours de réponse, le serveur peut interrompre l’écriture. Les octets déjà acceptés par le flux peuvent encore parvenir au client.

Le serveur se sert du nombre d’octets acceptés pour déterminer ce qu’il reste à écrire, puis vérifie si l’état de l’abonnement l’autorise à poursuivre. De son côté, le client utilise le préfixe de longueur pour savoir si la réponse est complète. Ce **raisonnement local** permet aux développeurs et aux [agents de programmation IA](AGENTS.md) d’implémenter et de tester chaque extrémité de la connexion selon le format de message convenu, sans suivre l’exécution des fonctions de rappel de l’autre.

## Installation

```sh
go get code.hybscloud.com/zqic
```

Utilisez Go 1.27 ou une version ultérieure. Le service nécessite Linux 6.18 ou une version ultérieure avec `io_uring` activé sur amd64, arm64, riscv64 ou loong64. La compilation par défaut pour arm64 nécessite FEAT_LSE2.

Par défaut, chaque anneau enregistre 64 Mio de tampons. Pour tenir compte des files du noyau, prévoyez environ 80 Mio par anneau dans la configuration par défaut. Incluez tous les anneaux utilisés par le même compte dans le calcul de `RLIMIT_MEMLOCK`. Consultez les [exemples de dimensionnement d’urex](https://github.com/hayabusa-cloud/urex/blob/v0.3.0/docs/performance.md#locked-memory).

## Exécuter un serveur avec urex

Depuis la racine du dépôt, essayez [un client et un serveur sur l’interface de bouclage](service_opening_linux_test.go). Le test génère ses propres certificats. Comme le serveur ci-dessous, il utilise [`PrepareOpening`](transport.md#opening-a-connection), qui renvoie une erreur si le mode FIPS 140 de Go est activé.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestServiceDirectOpening$' .
```

Les deux cas `udp4` et `udp6` doivent afficher `PASS`. Dans chaque cas, les deux extrémités s’authentifient mutuellement, échangent des trames DATAGRAM et transmettent `"ordered"` sur un flux.

Une instance de `Service` partage un socket UDP entre plusieurs connexions. Une seule goroutine exécute la boucle d’événements d’urex et gère les négociations TLS 1.3, les échanges de paquets, les échéances et les fonctions de rappel. Appelez toutes les méthodes du service, y compris `Wake`, depuis cette goroutine. Si une fonction de rappel se bloque, toutes les connexions de la boucle prennent du retard.

Pour commencer, créez un serveur qui accepte une connexion sur `127.0.0.1:4433`, affiche le protocole applicatif négocié et s’arrête. Les deux blocs de code forment le corps de `func serve(ctx context.Context, cert tls.Certificate) error`. Fournissez un certificat ECDSA ou Ed25519 accompagné de sa clé privée.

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

Après avoir lié le socket, appelez `PrepareOpening` une fois par connexion entrante. Si `Accept` réussit, le service réserve une place pour la connexion et prend en charge `opening`. Si `Accept` échoue, vous pouvez réessayer avec le même objet `opening` ou le fermer. La boucle d’événements pilote la négociation TLS pendant l’exécution de `rt.Run`.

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

Si la connexion est déjà authentifiée, utilisez [`Adopt`](transport.md#adopting-an-established-connection) pour la rattacher au service.

### Servir plusieurs clients

Dans cet exemple, `rt.Stop()` demande l’arrêt de tout l’environnement d’exécution. Dès que la fonction de rappel rend la main, `rt.Run` lance la procédure d’arrêt. Pour servir plusieurs clients, laissez tourner la boucle et appelez `PrepareOpening` avant chaque appel à `Accept`. Pour fixer `Capacity`, comptez à la fois les demandes d’acceptation en attente et les connexions actives.

Utilisez la référence `ConnRef` transmise à `OnError` pour traiter chaque échec de négociation séparément. Une référence de valeur zéro indique une erreur irrécupérable du service UDP. Lors d’un [arrêt normal](transport.md#closing-a-connection-or-the-service), le service signale `urex.ErrClosed` pour chaque ouverture en attente, avec la référence correspondante.

## Écrire une réponse quand le tampon se remplit

Une fois la négociation terminée, le serveur de télémétrie peut confirmer un abonnement existant. Dans `OnEstablished`, remplacez `rt.Stop()` par `flight, ok := ref.Flight()`. Si `ok` vaut `true`, appelez `openReply(flight)` pour ouvrir un flux unidirectionnel.

Le bloc suivant contient le corps de la fonction `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Pour que le client puisse reconnaître une réponse complète, le serveur fait précéder les deux octets de `"ok"` de la longueur du contenu, codée sur quatre octets dans l’ordre réseau.

Comme l’abonnement peut expirer entre deux écritures, le serveur passe deux fonctions de rappel à `Service.Append`. Avant chaque tentative d’écriture, `grant` vérifie `msg.allowed`. À la fin du traitement, `done` enregistre le nombre total d’octets acceptés et l’erreur finale. Cette fonction ferme également le flux en écriture si l’écriture aboutit ou si l’application retire son autorisation.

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

Pour envoyer la réponse, utilisez l’objet d’écriture `w` renvoyé par `openReply`. Dans la boucle d’événements, créez `msg := &reply{allowed: true}` et vérifiez si `msg.send(svc, w)` renvoie une erreur.

Si `Append` renvoie `nil`, le service a mis la demande en file d’attente et se charge des nouvelles tentatives. Conservez `data` sans modification jusqu’à l’appel de `done`. Si `Append` renvoie une erreur, la demande reste à la charge de l’appelant et le service n’appellera pas `done`.

### Reprise d’une écriture soumise à autorisation

Pour chaque [tentative d’écriture](service_write_linux.go), le service décrit l’opération avec [kont](https://pkg.go.dev/code.hybscloud.com/kont) et l’exécute avec [takt](https://pkg.go.dev/code.hybscloud.com/takt) sur la goroutine qui pilote urex.

Par exemple, si `OpeningConfig.StreamSendBufferSize` vaut `4`, l’en-tête remplit le tampon. La première écriture interne renvoie `(4, iox.ErrWouldBlock)`.

Ce résultat d’[iox](https://pkg.go.dev/code.hybscloud.com/iox) indique à la fois le nombre d’octets écrits et la saturation du tampon. Le service conserve le nombre cumulé d’octets acceptés dans un état résiduel de [tempo](https://pkg.go.dev/code.hybscloud.com/tempo). Ce total détermine **où reprendre l’écriture**. Même si QUIC retransmet l’en-tête, l’écriture suivante reprend à `data[4:]`.

Un accusé de réception (ACK) peut libérer assez de place dans le tampon pour les deux octets restants. L’état de l’abonnement détermine toujours **si l’écriture reste autorisée**. Avant chaque nouvelle tentative, le service appelle le prédicat `grant` de type [`cove.Req`](https://pkg.go.dev/code.hybscloud.com/cove#Req) dans la même boucle d’événements.

| Événement après l’écriture de l’en-tête | Appel en fin d’opération | Données acceptées localement |
| --- | --- | --- |
| Un ACK libère de la place alors que l’abonnement est toujours actif. | `done(6, nil)` | En-tête et `"ok"` |
| L’abonnement expire avant l’écriture suivante. | `done(4, zqic.ErrAppendDenied)` | En-tête seul |

À l’expiration de l’abonnement, affectez `false` à `msg.allowed` dans la boucle d’événements et vérifiez le résultat de `svc.Wake()`. Si l’appel réussit, le service programme la vérification des autorisations de toutes les demandes en attente, même si le socket est inactif.

Pour vérifier une modification de la règle d’expiration, essayez les deux valeurs de `msg.allowed` après l’écriture de l’en-tête et comparez les arguments de `done` aux résultats du tableau.

Dans les deux cas, `w.CloseWrite()` demande l’envoi de FIN à la position `n`, qui correspond au compteur d’octets que reçoit `done`. Envoyez la réponse suivante sur un nouveau flux pour éviter que ses octets ne complètent un message tronqué.

## Lire un message précédé de sa longueur

Même après l’appel à `done(6, nil)` sur le serveur, il se peut que l’application cliente n’ait encore lu aucun octet. Comme QUIC livre les octets dans l’ordre au sein de chaque flux, le client peut lire le préfixe de longueur avant de décoder le contenu.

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

Si `Readable(4)` renvoie `iox.ErrWouldBlock`, rendez la main à la boucle d’événements. Rappelez `readLength` dans `OnReadable` dès que l’en-tête est complet ou que le flux prend fin. L’attente n’accorde aucun crédit de réception supplémentaire. Le flux et la connexion doivent chacun disposer d’au moins quatre octets de crédit.

Par exemple, si le flux prend fin après les trois premiers octets de l’en-tête, `readLength` renvoie `io.EOF` sans les consommer. Utilisez `Peek` pour les examiner et `Consume(3)` pour les libérer, puis écartez le message incomplet.

Une fois l’en-tête lu, mémorisez pour chaque flux le nombre d’octets du contenu qu’il reste à lire (`2` ici). Appelez aussitôt `Peek`, car les données peuvent déjà être disponibles. Dans les segments empruntés en lecture seule, décodez ou copiez uniquement les octets du message en cours. Libérez les octets traités avec `Consume(n)`.

[Poursuivez la lecture jusqu’à la fin du flux](transport.md#receive-grants-and-stream-retirement). Si une lecture renvoie `iox.ErrWouldBlock`, conservez le nombre d’octets restants et reprenez la lecture dans `OnReadable`. Si `io.EOF` survient avant la fin du contenu, écartez le message incomplet.

Pour un client qui utilise [sess](https://pkg.go.dev/code.hybscloud.com/sess), chaque réponse correspond à une seule [opération de réception](agents/host/retries.md#deliver-a-typed-result). Laissez-la en attente jusqu’à ce que l’application ait décodé la valeur complète, puis reprenez-la une seule fois avec `"ok"`. Si le flux se termine prématurément, abandonnez l’opération en attente et démarrez-en une autre pour le flux suivant.

### Ce que le client peut déduire de la réponse

Le client peut recevoir FIN avant que tous les octets du flux lui soient parvenus. Supposons qu’il ait consommé les quatre octets de l’en-tête et reçu FIN, mais qu’il attende encore les deux octets du contenu. La position finale permet de distinguer une réponse tronquée d’une réponse dont certains octets restent à recevoir.

| `r.FinalSize()` | Erreur renvoyée par `r.Peek()` | Action du client |
| --- | --- | --- |
| `(4, true)` | `io.EOF` | Le flux prend fin juste après l’en-tête. Écartez la réponse incomplète. |
| `(6, true)` | `iox.ErrWouldBlock` | Il manque deux octets. Reprenez la lecture dans `OnReadable`. |

Une fois `"ok"` décodé, le client sait que le serveur a confirmé l’abonnement. Celui-ci a pu expirer entre-temps. Si le client doit vérifier la validité de l’abonnement au moment de l’utiliser, incluez l’heure d’expiration dans la réponse et précisez comment tenir compte du décalage entre les horloges.

## Limiter le nombre de flux simultanés

Dans cet exemple, le serveur ouvre un nouveau flux unidirectionnel pour chaque réponse. Comme le client fixe la limite de flux entrants, le serveur peut devoir attendre avant d’ouvrir le suivant.

### Flux sortants

Si `OpenUniStream` renvoie `zqic.ErrStreamLimit`, appelez [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si le résultat est `nil`, réessayez immédiatement. Si le résultat est `iox.ErrWouldBlock`, réessayez dans `wake` lorsque le pair augmente la limite. L’attente ne réserve aucun identifiant de flux.

### Flux entrants

Par exemple, le client peut n’accepter qu’un flux unidirectionnel à la fois. Commencez par `p := zqic.DefaultTransportParams()`. Laissez `InitialMaxStreamsUni` à zéro et accordez au moins quatre octets de crédit dans `InitialMaxStreamDataUni` et `InitialMaxData` pour recevoir l’en-tête. Passez `&p` dans `OpeningConfig.Params`.

Appelez ensuite [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) dans `OnEstablished`. Conserver le dernier octet après FIN retarde l’ouverture du flux suivant. Réduire la fenêtre préserve le crédit déjà accordé.

## Envoyer un DATAGRAM

Le serveur peut transmettre les relevés en temps réel sur la même connexion sans ouvrir de flux supplémentaire. Si seule la dernière mesure compte, envoyez chaque échantillon dans un seul DATAGRAM QUIC. Chaque DATAGRAM préserve les limites du message, ce qui permet à l’application d’omettre le préfixe de longueur. QUIC ne retransmet pas les DATAGRAM perdus.

- Pour en recevoir, donnez une valeur positive à `MaxDatagramFrameSize` dans `OpeningConfig.Params`. Si vous indiquez `Params`, ces paramètres remplacent les valeurs par défaut à l’ouverture de la connexion. Fixez donc aussi les limites de flux et d’octets.
- Avant l’envoi, exécutez `limit, ok := flight.MaxDatagramPayload()`. Si `ok` vaut `true` et que `len(data) <= limit`, appelez `flight.QueueDatagram(data)`. En cas de succès, la file contient une copie des données et vous pouvez réutiliser le tampon immédiatement.

## Reprendre un envoi bloqué

Si une écriture sur un flux ou l’envoi d’un DATAGRAM renvoie `iox.ErrWouldBlock`, vérifiez d’abord quelle quantité de données a été acceptée. Par exemple, si `w.Write(data)` renvoie `(4, iox.ErrWouldBlock)`, l’appelant peut réutiliser les quatre premiers octets du tampon et doit conserver `data[4:]` pour `OnWritable`.

| Appel | Résultat local | Nouvelle tentative |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | Le flux a copié les `n` premiers octets. | Écrivez uniquement `data[n:]` dans la fonction de rappel `OnWritable` configurée. |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | Une écriture était déjà en cours ou la file était pleine. La demande n’a pas été mise en file. | Si `w` est occupé, soumettez à nouveau la demande entière depuis le rappel `done` de l’opération précédente. Si la file est pleine, attendez que la fin d’une autre opération libère une place. |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | La file était pleine et aucun octet n’a été copié. Aucun rappel ne signale qu’une place se libère. | Envoyez l’échantillon suivant ou soumettez à nouveau l’échantillon entier dans la boucle d’événements à l’expiration d’un temporisateur ou lors d’un autre événement de l’application. |

Seuls `Write` et `Writable` demandent un rappel `OnWritable` en cas de manque de place. Une fois la demande acceptée par `Append`, le service gère les nouvelles tentatives et préserve les attentes en cours. Consultez le [guide des reprises](agents/host/retries.md).

## Exécuter les exemples et les tests

Pour vérifier ces comportements, exécutez les tests suivants depuis la racine du dépôt. L’[index du code Go](agents/source.md) relie chaque opération à son implémentation.

1. Lancez l’[exemple de socket](example_linux_test.go) et les tests d’écriture soumise à autorisation. `TestServiceFramedAppend` vérifie que le destinataire reçoit uniquement l’en-tête sur le premier flux et la réponse complète sur le suivant.
2. Vérifiez [l’authentification TLS mutuelle, les flux et les DATAGRAM](service_opening_linux_test.go) sur IPv4 et IPv6.
3. Vérifiez le [crédit d’ouverture de flux](service_linux_test.go) lorsque le socket est inactif et lorsque le lecteur conserve le dernier octet.
4. Vérifiez l’arrêt et les limites de la file de soumission. Dans `TestServiceRuntimeStopAfterAppend`, la fonction de rappel arrête l’environnement d’exécution dès que le flux a accepté quatre octets. Le destinataire ne reçoit aucun octet.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(GuardedAppend|FramedAppend|AppendWritable))$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Vérification](agents/verification.md) · [Mesures de performance](agents/verification.md#hosted-benchmarks) · [Protection des paquets](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
