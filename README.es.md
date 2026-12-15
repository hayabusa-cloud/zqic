# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` implementa QUIC v1 para clientes y servidores escritos en Go. Usa un flujo bidireccional fiable para una petición y su respuesta. En la misma conexión, puedes enviar la posición de un jugador en un DATAGRAM cuando cada actualización sustituye a la anterior.

En Linux, `Service` permite compartir un socket UDP entre varias conexiones. Una sola goroutine ejecuta el bucle de eventos de [urex](https://pkg.go.dev/code.hybscloud.com/urex). Gestiona la negociación TLS 1.3, el envío y la recepción de paquetes y los plazos de cada conexión. También ejecuta las funciones de retorno. Si una de ellas se bloquea, retrasa todas las conexiones del bucle.

## Instalación

```sh
go get code.hybscloud.com/zqic
```

Usa Go 1.27 o posterior. El servicio requiere Linux 6.18 o posterior con io_uring habilitado en amd64, arm64, riscv64 o loong64. La compilación predeterminada para arm64 requiere FEAT_LSE2. Permite que el anillo predeterminado bloquee 64 MiB de memoria.

## Aceptar una conexión con urex

Este servidor acepta una conexión en `127.0.0.1:4433`, muestra el protocolo de aplicación negociado y termina. Los dos bloques siguientes forman el cuerpo de `func serve(ctx context.Context, cert tls.Certificate) error`. Pasa un certificado ECDSA o Ed25519 con su clave privada.

Registra `svc.Middleware()` una sola vez. Vincula un socket UDP a la dirección local con [sock](https://pkg.go.dev/code.hybscloud.com/sock) y pasa su descriptor a `BindFD`. Si la llamada tiene éxito, el servicio se hace cargo del socket y lo cierra al detenerse. Llama a todos los métodos del servicio, incluido `Wake`, desde la goroutine que ejecuta el bucle de eventos.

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

Prepara la negociación TLS antes de iniciar el bucle. Si `Accept` tiene éxito, reserva una plaza para la conexión y el servicio se hace cargo de `opening`. Si falla, puedes volver a intentarlo o cerrar `opening`. La negociación se lleva a cabo en `rt.Run`.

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

Configura el cliente con el nombre del servidor y un conjunto de certificados raíz de confianza e incluye `example/1` en su lista ALPN. Si la negociación tiene éxito, el servidor muestra `example/1`. Si el cliente solo ofrece `different/1`, `OnError` cancela la ejecución del bucle y `serve` devuelve el error de TLS.

En este ejemplo, `rt.Stop()` solicita que se detenga todo el entorno de ejecución. Cuando termina la función de retorno, `rt.Run` se encarga del cierre. Para atender a varios clientes, mantén el bucle en marcha y llama a `PrepareOpening` antes de cada `Accept`. Al fijar `Capacity`, cuenta tanto las aceptaciones pendientes como las conexiones activas.

En `OnError`, usa `ConnRef` para gestionar un fallo de negociación sin desconectar a los demás clientes. Una referencia con valor cero indica un error irrecuperable del servicio UDP. Durante el cierre normal, cada solicitud de conexión pendiente genera un error `urex.ErrClosed` con su propia referencia. [Cierre de una conexión o del servicio](transport.md#closing-a-connection-or-the-service)

Los clientes usan `ClientRole` con `Dial`. Para incorporar una conexión ya autenticada, usa `Adopt`. [Configuración del cliente y del servidor](transport.md#running-on-urex)

## Escribir una respuesta cuando se llena el búfer

Para enviar una respuesta, sustituye `rt.Stop()` por `flight, ok := ref.Flight()` en `OnEstablished`. Si `ok` vale `true`, abre un flujo unidireccional con `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

La respuesta contiene un campo de longitud de cuatro bytes en orden big-endian seguido de `"ok"`. En el bucle de eventos, crea `msg := &reply{allowed: true}` y llama a `msg.send(svc, w)` con el escritor `w` que devuelve `openReply`. El servicio consulta `grant` antes de cada intento de escritura.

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

Si `Append` devuelve `nil`, el servicio ha puesto la solicitud en la cola. Conserva `data` sin cambios hasta que se ejecute `done`. Con `OpeningConfig.StreamSendBufferSize` en `4`, la cabecera llena el búfer de envío.

| Tras escribir la cabecera | Llamada al terminar | Datos aceptados localmente |
| --- | --- | --- |
| Un acuse de recibo (ACK) libera espacio y el permiso sigue vigente. | `done(6, nil)` | Cabecera y `"ok"` |
| Mientras la carga útil espera espacio, el bucle asigna `false` a `msg.allowed` y llama a `svc.Wake()`. | `done(4, zqic.ErrAppendDenied)` | Solo la cabecera |

En `done`, `n` indica cuántos bytes se han aceptado localmente. La función de retorno puede indicar que la escritura tuvo éxito antes de que el otro extremo reciba la carga útil.

Aquí `w.CloseWrite()` fija el desplazamiento final en `n`. Si revocas el permiso, la cabecera aún puede llegar al otro extremo. Envía la siguiente respuesta por otro flujo para que sus bytes no completen el mensaje abandonado.

La parte de la escritura que debes reintentar depende de qué llamada devuelva `iox.ErrWouldBlock`.

- `Append` rechazó la solicitud porque el escritor estaba ocupado o la cola estaba llena. El servicio no llamará a `done` para esa solicitud. Cuando haya espacio, vuelve a enviar la solicitud completa al mismo `w`.
- Si la llamada directa a `w.Write(data)` aceptó `n` bytes, reintenta la escritura en `OnWritable` solo con `data[n:]`.

[Escrituras con comprobación de permisos](transport.md#guarded-stream-writes) · [Reanudar una escritura con iox](transport.md#resuming-a-write-with-iox)

## Leer un mensaje con prefijo de longitud

QUIC conserva el orden de los bytes de cada flujo. La aplicación delimita los mensajes. En `OpeningConfig.OnReadable`, pasa el lector a `func readLength(r zqic.StreamReader) (uint32, error)`. Si la lectura tiene éxito, la función consume exactamente cuatro bytes, incluso si la cabecera se reparte entre los dos segmentos que devuelve `Peek`.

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

Sigue leyendo hasta que termine el flujo o recibas `iox.ErrWouldBlock`. Si la lectura se bloquea a mitad de la carga útil, guarda el número de bytes pendientes y reanuda la lectura en `OnReadable`.

Si recibes `io.EOF` antes de completar la cabecera o la carga útil, consume los bytes restantes y descarta el mensaje. Es lo que sucede en el ejemplo anterior cuando solo llega la cabecera de la respuesta. [Lectura de un flujo](transport.md#receive-grants-and-stream-retirement)

## Limitar el número de flujos simultáneos

### Flujos salientes

Si `OpenUniStream` devuelve `zqic.ErrStreamLimit`, llama a [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si devuelve `nil`, reintenta la apertura de inmediato. Si devuelve `iox.ErrWouldBlock`, reinténtala en `wake` cuando el otro extremo aumente el límite. La espera no reserva ningún identificador de flujo.

### Flujos entrantes

Para admitir un solo flujo unidireccional a la vez, empieza con `p := zqic.DefaultTransportParams()`. Deja `InitialMaxStreamsUni` en cero y asigna al menos cuatro bytes a cada límite, `InitialMaxStreamDataUni` e `InitialMaxData`, para recibir la cabecera. Pasa `&p` en `OpeningConfig.Params`.

En `OnEstablished`, llama a [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams). Retener el último byte tras recibir FIN retrasa la apertura del siguiente flujo. Reducir la ventana conserva el crédito ya concedido.

## Enviar un DATAGRAM

Cada DATAGRAM de QUIC transporta un mensaje. QUIC no retransmite los DATAGRAM perdidos.

- Para recibirlos, asigna un valor positivo a `MaxDatagramFrameSize` en `OpeningConfig.Params`. Al especificar `Params` sustituyes los valores predeterminados de apertura, así que configura también los límites de flujos y bytes.
- Antes de enviar uno, ejecuta `limit, ok := flight.MaxDatagramPayload()`. Si `ok` vale `true` y se cumple `len(data) <= limit`, llama a `flight.QueueDatagram(data)`. Si la operación tiene éxito, la cola ya contiene una copia y puedes reutilizar el búfer de inmediato.

[Límites y resultados de la cola de DATAGRAM](transport.md#unreliable-datagrams)

## Ejecutar los ejemplos y las pruebas

Ejecuta estos comandos desde la raíz del repositorio.

1. Ejecuta el [ejemplo del socket](example_linux_test.go) y las pruebas de escritura con permisos. `TestServiceFramedAppend` comprueba que el destinatario recibe solo la cabecera en el primer flujo y la respuesta completa en el siguiente.
2. Comprueba [la autenticación TLS mutua, los flujos y los DATAGRAM](service_opening_linux_test.go) sobre IPv4 e IPv6.
3. Comprueba el [crédito para abrir flujos](service_linux_test.go) cuando el socket está inactivo y cuando el lector retiene el último byte.
4. Comprueba el cierre y los límites de envío de operaciones al kernel. En `TestServiceRuntimeStopAfterAppend`, el escritor acepta cuatro bytes y la función de finalización detiene el entorno de ejecución. El otro extremo no recibe ningún byte.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Verificación](agents/verification.md) · [Pruebas de rendimiento](agents/verification.md#hosted-benchmarks) · [Protección de paquetes](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
