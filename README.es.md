# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` ejecuta clientes y servidores QUIC v1 en el bucle de eventos de [urex](https://pkg.go.dev/code.hybscloud.com/urex). Una sola goroutine gestiona TLS 1.3, el envío y la recepción de paquetes y los plazos de varias conexiones en un mismo socket UDP. Usa un flujo fiable para una petición y su respuesta. En la misma conexión, puedes enviar la posición de un jugador en un DATAGRAM de QUIC si la siguiente actualización puede sustituir a la anterior.

## Instalación

```sh
go get code.hybscloud.com/zqic
```

Usa Go 1.27 o posterior. El servicio de urex funciona en Linux 6.18 o posterior con io_uring habilitado en amd64, arm64, riscv64 y loong64. La compilación predeterminada para arm64 requiere FEAT_LSE2. Permite que el anillo predeterminado bloquee 64 MiB de memoria.

## Aceptar una conexión con urex

Este servidor escucha en `127.0.0.1:4433`, muestra el protocolo de aplicación negociado y termina. Los dos bloques siguientes forman el cuerpo de `func serve(ctx context.Context, cert tls.Certificate) error`. Pasa un certificado ECDSA o Ed25519 con su clave privada.

Incorpora `svc.Middleware()` una sola vez y usa [sock](https://pkg.go.dev/code.hybscloud.com/sock) para vincular un socket UDP a la dirección local. Si `BindFD` tiene éxito, el servicio se hace cargo del socket hasta que finalice el cierre del entorno de ejecución. Llama a todos los métodos del servicio, incluido `Wake`, desde la goroutine que ejecuta urex.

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

Prepara la negociación antes de iniciar el bucle. Si `Accept` tiene éxito, se hace cargo de los recursos preparados y reserva una plaza para la conexión. `rt.Run` se encarga de la negociación.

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

Configura el cliente con el nombre del servidor y un conjunto de certificados raíz de confianza e incluye `example/1` en su lista ALPN. Si la negociación tiene éxito, el servidor muestra `example/1`. Si el cliente solo ofrece `different/1`, `OnError` cancela la ejecución y `serve` devuelve el error de TLS.

Para atender a varios clientes, mantén el bucle en marcha y llama a `Accept` con una preparación nueva para cada cliente. Las aceptaciones pendientes y las conexiones activas comparten el límite de `Capacity`. Usa el `ConnRef` que recibe `OnError` para tratar los errores de cada conexión por separado. Una referencia con valor cero indica un error terminal del servicio de E/S UDP. Los clientes usan `ClientRole` y `Dial`. Para incorporar una conexión ya autenticada, usa `Adopt`. [Configuración del cliente y del servidor](transport.md#running-on-urex)

## Escribir una respuesta cuando se llena el búfer

En el servidor anterior, llama `ref` al primer parámetro de `OnEstablished` y sustituye `rt.Stop()` por `flight, ok := ref.Flight()`. Si `ok` es `true`, usa esta función en el bucle de eventos para abrir un flujo unidireccional de respuesta. Devuelve `(zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Usa el escritor `w` para enviar `"ok"` con un prefijo de cuatro bytes que indica su longitud en orden big-endian. Solo el bucle de eventos gestiona el estado de la aplicación `session`. Inicializa `session.mayReply` con `true`. El servicio comprueba su valor antes de cada intento de escritura.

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

Si `Append` devuelve `nil`, conserva los bytes sin cambios hasta que se ejecute `done`. Con `OpeningConfig.StreamSendBufferSize` en `4`, la cabecera llena por completo el búfer vacío.

- Si el permiso sigue vigente, un acuse de recibo (ACK) libera espacio para `"ok"` y el servicio llama a `done(6, nil)`.
- Para revocar el permiso mientras la carga útil espera espacio, asigna `false` a `session.mayReply` y llama a `svc.Wake()` desde el bucle de eventos. El servicio llama a `done(4, zqic.ErrAppendDenied)`. El destinatario aún puede recibir la cabecera.

`n` cuenta los bytes aceptados localmente, incluida la cabecera. En ambos casos, `w.CloseWrite()` indica el fin del flujo en esa posición. Envía la siguiente respuesta por otro flujo para que sus bytes no completen un mensaje abandonado.

Si el escritor está ocupado o la cola está llena, `Append` devuelve `iox.ErrWouldBlock` sin llamar a `done`. Cuando haya espacio, vuelve a intentar la petición completa con el mismo `w`. Si `w.Write(data)` devuelve `n, iox.ErrWouldBlock`, reintenta solo `data[n:]`. [Escrituras con comprobación de permisos](transport.md#guarded-stream-writes) · [Reanudar una escritura con iox](transport.md#resuming-a-write-with-iox)

## Leer un mensaje con prefijo de longitud

QUIC entrega los bytes de cada flujo en orden. En `OpeningConfig.OnReadable`, pasa el lector a `func readLength(r zqic.StreamReader) (uint32, error)`. Si la cabecera de cuatro bytes se reparte entre el final y el principio del búfer circular de recepción, la función la reconstruye a partir de los dos segmentos que devuelve `Peek`.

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

Si `Readable(4)` devuelve `iox.ErrWouldBlock`, cede el control al bucle. Reintenta la lectura en `OnReadable` cuando se complete la cabecera o termine el flujo. La espera no concede crédito. Tanto el flujo como la conexión necesitan crédito suficiente para los cuatro bytes.

Guarda la longitud de la carga útil (`2` en este caso) y llama a `Peek` de inmediato. Los datos podrían estar ya disponibles. Decodifica o copia cada fragmento de los segmentos de solo lectura que presta el lector y libera los bytes procesados con `Consume(n)`. Sigue leyendo hasta obtener `iox.ErrWouldBlock` o llegar al final del flujo. Si recibes `io.EOF` antes de completar la cabecera o la carga útil, consume los bytes restantes y descarta el mensaje. [Lectura de un flujo](transport.md#receive-grants-and-stream-retirement)

## Limitar el número de flujos simultáneos

- Si `OpenUniStream` devuelve `zqic.ErrStreamLimit`, llama a [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si devuelve `nil`, reintenta la apertura de inmediato. Si devuelve `iox.ErrWouldBlock`, reinténtala en `wake` cuando el otro extremo aumente el límite.
- Para admitir un solo flujo unidireccional entrante a la vez, empieza con `p := zqic.DefaultTransportParams()`. Deja `InitialMaxStreamsUni` en cero y configura `InitialMaxStreamDataUni` e `InitialMaxData` con crédito suficiente para la cabecera. Pasa `&p` en `OpeningConfig.Params` y llama a [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) en `OnEstablished`. Retener el último byte tras recibir FIN retrasa la apertura del siguiente flujo. Reducir la ventana conserva el crédito ya concedido.

## Enviar un DATAGRAM

Cada DATAGRAM transporta un mensaje y puede perderse. Para recibir DATAGRAM, asigna un valor positivo a `MaxDatagramFrameSize` en `OpeningConfig.Params`. Al especificar `Params` sustituyes los parámetros de transporte predeterminados, así que configura también los límites de flujos y bytes. Antes de enviar, comprueba el tamaño máximo y la disponibilidad con `limit, ok := flight.MaxDatagramPayload()`. Si `flight.QueueDatagram(data)` tiene éxito, el servicio ya ha copiado la carga útil y puedes reutilizar el búfer de inmediato. [Límites y resultados de la cola de DATAGRAM](transport.md#unreliable-datagrams)

## Ejecutar los ejemplos y las pruebas

Desde la raíz del repositorio, ejecuta el [ejemplo del socket](example_linux_test.go) y las pruebas de escritura con permisos. `TestServiceFramedAppend` comprueba que el destinatario recibe solo la cabecera en el primer flujo y el mensaje completo en el siguiente. El segundo comando comprueba [la autenticación TLS mutua, los flujos y los DATAGRAM](service_opening_linux_test.go) sobre IPv4 e IPv6. El último comprueba el [crédito para abrir flujos](service_linux_test.go) cuando el socket está inactivo y cuando el lector retiene el último byte.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(Guarded|Framed)Append)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
```

[Verificación](agents/verification.md) · [Pruebas de rendimiento](agents/verification.md#hosted-benchmarks) · [Protección de paquetes](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
