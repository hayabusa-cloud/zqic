# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` implementa QUIC v1 para clientes y servidores escritos en Go. En Linux, el servicio se ejecuta sobre [urex](https://pkg.go.dev/code.hybscloud.com/urex), que utiliza `io_uring` para enviar y recibir datagramas UDP.

La API está diseñada para facilitar el **razonamiento local**. Cada operación de envío especifica cuántos datos acepta, cuándo se puede reutilizar el búfer y quién se encarga de los reintentos. Con estas garantías y un protocolo de aplicación común, los desarrolladores y los [agentes de programación con IA](AGENTS.md) pueden implementar y comprobar cada extremo por separado.

Por ejemplo, un servidor de telemetría puede confirmar una suscripción por un flujo fiable y enviar las mediciones en tiempo real por la misma conexión mediante DATAGRAM, sin garantía de entrega. Si la suscripción caduca durante el intercambio, el servidor puede dejar de escribir la respuesta. Los bytes ya escritos aún pueden llegar al cliente.

## Instalación

```sh
go get code.hybscloud.com/zqic
```

Usa Go 1.27 o posterior. El servicio requiere Linux 6.18 o posterior con `io_uring` habilitado en amd64, arm64, riscv64 o loong64. La compilación predeterminada para arm64 requiere FEAT_LSE2. Permite que el anillo predeterminado bloquee 64 MiB de memoria.

## Ejecutar un servidor con urex

Cada `Service` comparte un socket UDP entre varias conexiones. Una sola goroutine ejecuta el bucle de eventos de urex y gestiona la negociación TLS 1.3, el envío y la recepción de paquetes, los plazos y las funciones de retorno. Llama a todos los métodos del servicio, incluido `Wake`, desde esa goroutine. Si una función de retorno se bloquea, retrasa todas las conexiones del bucle.

Este servidor acepta una conexión en `127.0.0.1:4433`, muestra el protocolo de aplicación negociado y termina. Los dos bloques de código forman el cuerpo de `func serve(ctx context.Context, cert tls.Certificate) error`. Pasa un certificado ECDSA o Ed25519 con su clave privada.

### Vincular el socket UDP

Registra `svc.Middleware()` una sola vez al crear el entorno de ejecución. Usa [sock](https://pkg.go.dev/code.hybscloud.com/sock) para vincular el socket a la dirección local y pasa su descriptor a `BindFD`. Si la llamada tiene éxito, el servicio se hace cargo del socket y lo cierra al detenerse.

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

### Aceptar una conexión

Prepara la negociación TLS y pasa `opening` a `Accept`. Si la llamada tiene éxito, el servicio reserva una plaza para la conexión y se hace cargo de `opening`. Si falla, puedes volver a intentarlo o cerrar el recurso. El bucle de eventos se encarga de la negociación durante la ejecución de `rt.Run`.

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

En el cliente, usa `ClientRole` con `Dial`. Configura el nombre del servidor y un conjunto de certificados raíz de confianza e incluye `example/1` en la lista ALPN. Si la negociación tiene éxito, el servidor muestra `example/1`. Si el cliente solo ofrece `different/1`, `OnError` cancela la ejecución del bucle y `serve` devuelve el error de TLS.

Para hacerte cargo de una conexión ya autenticada, usa `Adopt`. [Configuración del cliente y del servidor](transport.md#running-on-urex)

### Atender a varios clientes

En este ejemplo, `rt.Stop()` solicita que se detenga todo el entorno de ejecución. Cuando termina la función de retorno, `rt.Run` inicia el cierre. Para atender a varios clientes, mantén el bucle en marcha y llama a `PrepareOpening` antes de cada `Accept`. Al fijar `Capacity`, cuenta tanto las aceptaciones pendientes como las conexiones activas.

Usa la referencia `ConnRef` que recibe `OnError` para tratar cada fallo de negociación por separado. Una referencia con valor cero indica un error irrecuperable del servicio UDP. Durante el cierre normal, cada solicitud de conexión pendiente genera un error `urex.ErrClosed` con su propia referencia. [Cierre de una conexión o del servicio](transport.md#closing-a-connection-or-the-service)

## Escribir una respuesta cuando se llena el búfer

Para confirmar una suscripción existente al terminar la negociación, sustituye `rt.Stop()` por `flight, ok := ref.Flight()` en `OnEstablished`. Si `ok` vale `true`, abre un nuevo flujo unidireccional. El siguiente bloque contiene el cuerpo de `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

La respuesta empieza con un campo de longitud de cuatro bytes en orden big-endian, seguido de los dos bytes de `"ok"`. En el bucle de eventos, crea `msg := &reply{allowed: true}` y llama a `msg.send(svc, w)` con el escritor `w` que devuelve `openReply`.

Pasa dos funciones a `Service.Append`. Antes de cada intento de escritura, `grant` consulta `msg.allowed` para comprobar si la suscripción sigue activa. Al finalizar la solicitud, `done` registra el resultado y cierra el lado de escritura del flujo si la operación se completa o se deniega el permiso.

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

Si `Append` devuelve `nil`, el servicio ha puesto la solicitud en la cola y se encarga de los reintentos. Conserva `data` sin cambios hasta que se ejecute `done`. Si `Append` devuelve un error, la solicitud sigue en tus manos y el servicio no llamará a `done`.

### Cómo se reanuda una escritura sujeta a autorización

El [servicio](service_write_linux.go) representa cada intento de escritura como una operación de [kont](https://pkg.go.dev/code.hybscloud.com/kont). Si `OpeningConfig.StreamSendBufferSize` vale `4`, la primera escritura interna llena el búfer con la cabecera y devuelve `(4, iox.ErrWouldBlock)`. De acuerdo con el contrato de [iox](https://pkg.go.dev/code.hybscloud.com/iox), el servicio contabiliza los cuatro bytes antes de esperar a que se libere espacio.

El servicio usa un estado residual de [tempo](https://pkg.go.dev/code.hybscloud.com/tempo) para llevar la cuenta de los bytes aceptados. Ese total determina dónde reanudar la escritura. Incluso si QUIC retransmite la cabecera, la siguiente escritura empieza en `data[4:]`.

Un acuse de recibo (ACK) puede liberar espacio en el búfer. La aplicación decide si el servicio puede escribir `"ok"`. El servicio usa [cove](https://pkg.go.dev/code.hybscloud.com/cove) para evaluar `grant` en el mismo bucle de eventos en el que realiza la escritura.

| Evento tras escribir la cabecera | Llamada al terminar | Datos aceptados localmente |
| --- | --- | --- |
| Un ACK libera espacio mientras la suscripción sigue activa. | `done(6, nil)` | Cabecera y `"ok"` |
| La suscripción caduca. La aplicación asigna `false` a `msg.allowed` y llama a `svc.Wake()` desde el bucle de eventos. | `done(4, zqic.ErrAppendDenied)` | Solo la cabecera |

Si cambias la regla de caducidad, prueba ambos valores de `msg.allowed` tras escribir la cabecera y comprueba `n` y `err` en `done`. El valor de `n` es el total de bytes aceptados para esta respuesta a lo largo de todos los intentos.

En este ejemplo, `w.CloseWrite()` fija el desplazamiento final en `n`. Revocar el permiso no retira la cabecera ya escrita. Envía la respuesta siguiente en un flujo nuevo para que sus bytes no completen el mensaje anterior.

## Leer un mensaje con prefijo de longitud

`done(6, nil)` puede ejecutarse antes de que el cliente reciba la carga útil. QUIC conserva el orden de los bytes de cada flujo. El cliente usa el prefijo de longitud para saber cuándo ha recibido la respuesta completa.

En `OpeningConfig.OnReadable`, pasa el lector a `func readLength(r zqic.StreamReader) (uint32, error)`. Si la lectura tiene éxito, la función consume exactamente cuatro bytes, incluso si la cabecera se reparte entre los dos segmentos que devuelve `Peek`.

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

Si `Readable(4)` devuelve `iox.ErrWouldBlock`, cede el control al bucle de eventos. Reintenta la lectura en `OnReadable` cuando se complete la cabecera o termine el flujo. La espera no concede crédito. Tanto el flujo como la conexión necesitan crédito suficiente para los cuatro bytes.

Guarda para cada flujo el número de bytes que faltan de la carga útil (`2` en este caso). Llama a `Peek` de inmediato porque los datos podrían estar ya disponibles. De los segmentos de solo lectura que presta el lector, decodifica o copia solo los bytes del mensaje actual. Libera los bytes procesados con `Consume(n)`.

Sigue leyendo hasta que termine el flujo. Si una lectura devuelve `iox.ErrWouldBlock`, guarda el número de bytes pendientes y reanuda la lectura en `OnReadable`.

Si recibes `io.EOF` antes de completar el mensaje, consume los bytes restantes y descarta el mensaje incompleto. [Lectura de un flujo](transport.md#receive-grants-and-stream-retirement)

Si usas [sess](https://pkg.go.dev/code.hybscloud.com/sess) para describir el papel del receptor, mantén pendiente la [operación de recepción](transport.md#guarded-stream-writes) mientras decodificas la carga útil. Reanúdala una sola vez con el valor completo `"ok"`. Si el flujo termina justo después de la cabecera, descarta esa operación e inicia otra para el siguiente flujo.

### Qué puede deducir el cliente

Supón que la suscripción caduca después de que el escritor acepte los seis bytes, pero antes de que el cliente los lea. El cliente recibe el mismo `"ok"` que si la suscripción siguiera activa. Si debe comprobar la vigencia de la suscripción, el protocolo de aplicación puede incluir la hora de caducidad y especificar cómo tener en cuenta el desfase entre los relojes.

## Limitar el número de flujos simultáneos

Cuando cada respuesta utiliza un flujo nuevo, el límite que fija el otro extremo determina cuándo puedes abrir el siguiente.

### Flujos salientes

Si `OpenUniStream` devuelve `zqic.ErrStreamLimit`, llama a [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si devuelve `nil`, reintenta la apertura de inmediato. Si devuelve `iox.ErrWouldBlock`, reinténtala en `wake` cuando el otro extremo aumente el límite. La espera no reserva ningún identificador de flujo.

### Flujos entrantes

Para admitir un solo flujo unidireccional a la vez, empieza con `p := zqic.DefaultTransportParams()`. Deja `InitialMaxStreamsUni` en cero y asigna al menos cuatro bytes a cada límite, `InitialMaxStreamDataUni` e `InitialMaxData`, para recibir la cabecera. Pasa `&p` en `OpeningConfig.Params`.

En `OnEstablished`, llama a [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams). Retener el último byte tras recibir FIN retrasa la apertura del siguiente flujo. Reducir la ventana conserva el crédito ya concedido.

## Enviar un DATAGRAM

Si solo interesa la lectura más reciente, envía cada muestra en un único DATAGRAM de QUIC. Cada DATAGRAM conserva los límites del mensaje sin necesidad de abrir un flujo ni de añadir un prefijo de longitud en la aplicación. QUIC no retransmite los DATAGRAM perdidos.

- Para recibirlos, asigna un valor positivo a `MaxDatagramFrameSize` en `OpeningConfig.Params`. Al especificar `Params` sustituyes los valores predeterminados de apertura, así que configura también los límites de flujos y bytes.
- Antes de enviar uno, ejecuta `limit, ok := flight.MaxDatagramPayload()`. Si `ok` vale `true` y se cumple `len(data) <= limit`, llama a `flight.QueueDatagram(data)`. Si la operación tiene éxito, la cola ya contiene una copia y puedes reutilizar el búfer de inmediato.

## Reintentar un envío bloqueado

Si un envío devuelve `iox.ErrWouldBlock`, ten en cuenta primero los bytes ya aceptados. Por ejemplo, si `w.Write(data)` devuelve `(4, iox.ErrWouldBlock)`, reanuda la escritura con `data[4:]` en `OnWritable`.

| Llamada | Resultado local | Siguiente paso |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | El escritor aceptó `n` bytes. | Reintenta la escritura solo con `data[n:]` en la función de retorno `OnWritable` que hayas configurado. |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | El escritor estaba ocupado o la cola estaba llena. La solicitud no entró en la cola. | Cuando haya espacio, vuelve a enviar la solicitud completa al mismo `w`. |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | La cola estaba llena. No se copió ningún byte. | Cuando haya espacio, vuelve a enviar la muestra completa o envía otra más reciente. |

## Ejecutar los ejemplos y las pruebas

Ejecuta estas comprobaciones desde la raíz del repositorio. El [índice del código Go](agents/source.md) enlaza cada operación con su implementación.

1. Ejecuta el [ejemplo del socket](example_linux_test.go) y las pruebas de escritura con permisos. `TestServiceFramedAppend` comprueba que el destinatario recibe solo la cabecera en el primer flujo y la respuesta completa en el siguiente.
2. Comprueba [la autenticación TLS mutua, los flujos y los DATAGRAM](service_opening_linux_test.go) sobre IPv4 e IPv6.
3. Comprueba el [crédito para abrir flujos](service_linux_test.go) cuando el socket está inactivo y cuando el lector retiene el último byte.
4. Comprueba el cierre y los límites de envío de operaciones al kernel. En `TestServiceRuntimeStopAfterAppend`, la función de retorno detiene el entorno de ejecución después de que el escritor acepte cuatro bytes. El otro extremo no recibe ninguno.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Verificación](agents/verification.md) · [Pruebas de rendimiento](agents/verification.md#hosted-benchmarks) · [Protección de paquetes](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
