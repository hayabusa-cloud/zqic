# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

`zqic` ejecuta clientes y servidores QUIC en el bucle de eventos de `urex`. Con io_uring de Linux, un socket UDP puede atender muchas conexiones. Usa un flujo fiable para una petición y su respuesta, o un DATAGRAM de QUIC para una actualización de posición que la siguiente pueda sustituir. [Entorno de ejecución urex](https://pkg.go.dev/code.hybscloud.com/urex)

## Un servidor QUIC con urex

Los dos bloques siguientes forman el cuerpo de `func serve(ctx context.Context, serverTLS *tls.Config) error`. Configura `serverTLS` con un certificado estático ECDSA o Ed25519 y asigna `[]string{"example/1"}` a `NextProtos`. Primero, incorpora el servicio al entorno de ejecución y abre un socket en la interfaz de bucle local con `code.hybscloud.com/sock`.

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

Si `BindFD` tiene éxito, el socket queda a cargo del servicio hasta que se detiene el entorno de ejecución. Llama a `PrepareOpening` antes de entrar en el bucle de eventos. `Accept` reserva una plaza para el siguiente cliente y `rt.Run` se encarga de la negociación TLS.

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

Conecta un cliente a `127.0.0.1:4433` con la autoridad certificadora del servidor, el nombre de servidor correspondiente y `example/1` en su lista ALPN. Si la negociación tiene éxito, el servidor imprime `example/1` y termina. Si el cliente solo ofrece `different/1`, `OnError` cancela el contexto de ejecución y `serve` devuelve el error de TLS.

Un servidor compartido puede seguir atendiendo las demás conexiones cuando falla una negociación. Identifica la conexión afectada con el `ConnRef` que recibe `OnError`, ajusta `Capacity` al número de conexiones simultáneas y prepara una llamada a `Accept` por cada cliente nuevo. Una referencia con valor cero indica un error terminal del servicio de E/S UDP. En el cliente, usa `ClientRole` y llama a `Dial` con las direcciones local y remota. Para incorporar una conexión autenticada por separado, usa `Adopt`. [Configuración del cliente y del servidor](transport.md#running-on-urex)

## Enviar una respuesta cuando el búfer se llena

Si el servidor sigue en marcha después de la negociación, obtén la conexión con `flight, ok := ref.Flight()` en `OnEstablished`. Cuando `ok` vale `true`, esta función abre un flujo unidireccional para la respuesta y devuelve su escritor.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Si la función devuelve `zqic.ErrStreamLimit`, usa [`StreamAvailable`](transport.md#waiting-for-a-stream) para volver a intentarlo cuando el otro extremo permita abrir otro flujo unidireccional. En el extremo receptor, [`SetPeerStreamWindow`](transport.md#limiting-incoming-streams) permite admitir un flujo a la vez.

Guarda el escritor devuelto como `w`. Para enviar `abcdef`, asigna a `session.mayReply` el valor inicial `true`. El bucle de eventos comprueba el permiso antes de cada intento de escritura.

```go
grant := func(zqic.StreamWriter) bool { return session.mayReply }
done := func(n int, err error) {
	session.accepted, session.writeErr = n, err
}
return svc.Append(w, []byte("abcdef"), grant, done)
```

Si `Append` devuelve `nil`, el servicio se encarga de la petición. Conserva sus bytes sin cambios hasta que se ejecute `done`. Con `OpeningConfig.StreamSendBufferSize` en `4`, el primer intento puede aceptar `abcd`. Si el permiso sigue vigente cuando queda espacio, `done` registra seis bytes aceptados y un error `nil`. Si la aplicación revoca el permiso después de cuatro bytes, llama a `svc.Wake()` desde el bucle de eventos. En ese caso, `done` indica `4` y `zqic.ErrAppendDenied`.

El recuento indica cuántos bytes se han aceptado localmente. Si el escritor está ocupado o la cola de escrituras está llena, `Append` devuelve `iox.ErrWouldBlock` de inmediato. Cuando haya capacidad, vuelve a enviar la petición completa al mismo escritor `w`. Solo las peticiones admitidas dan lugar a una llamada a `done`. Si llamas directamente a `w.Write`, usa el recuento devuelto y vuelve a enviar solo `data[n:]`. [Escritura con comprobación de permisos](service_write_linux.go) · [Reanudar una escritura con iox](transport.md#resuming-a-write-with-iox)

## Recibir mensajes

Un flujo transporta bytes en orden. La aplicación elige cómo delimitar los mensajes de `sess`. Por ejemplo, puede anteponer a cada mensaje su longitud en bytes. `StreamReader.Peek` expone los bytes disponibles en uno o dos segmentos. Decodifica o copia los bytes que utilices, llama a `Consume(n)` para ese prefijo y reanuda el rol receptor cuando esté disponible el mensaje completo. Si la aplicación necesita confirmar que el par ha procesado la petición, puede esperar su respuesta. [Lectura de un flujo](transport.md#receive-grants-and-stream-retirement)

Si abandonas un mensaje con prefijo de longitud después de escribir una parte, llama a `w.CloseWrite()` y envía el siguiente mensaje por un flujo nuevo. En el mismo flujo, el receptor podría interpretar los bytes del segundo mensaje como parte del primero. Al recibir FIN, descarta cualquier mensaje incompleto.

Cada DATAGRAM lleva un mensaje completo y puede perderse en tránsito. Cuando el par anuncie `MaxDatagramFrameSize`, consulta `flight.MaxDatagramPayload()` y envía la actualización completa con `flight.QueueDatagram(data)`. Si la llamada tiene éxito, copia la carga útil y puedes reutilizar el búfer inmediatamente. [Límites y resultados de la cola de DATAGRAM](transport.md#unreliable-datagrams)

## Instalación y ejemplos

El módulo requiere Go 1.27 o posterior. El servicio de urex se ejecuta en Linux 6.18 o posterior con io_uring habilitado. La compilación predeterminada para arm64 requiere FEAT_LSE2. El anillo predeterminado del ejemplo necesita un límite de memoria bloqueada de al menos 64 MiB.

```sh
go get code.hybscloud.com/zqic
```

Desde una copia del repositorio `zqic`, el primer comando ejecuta el ejemplo del socket y comprueba los dos resultados de la escritura con permiso. El segundo comprueba la autenticación mutua y el intercambio de datos de flujo y DATAGRAM por IPv4 e IPv6. También verifica que el servidor compartido pueda rechazar el ALPN de un cliente y aceptar al siguiente en el mismo socket. [Ejemplo del socket](example_linux_test.go) · [Pruebas de cliente y servidor](service_opening_linux_test.go)

```sh
go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestServiceGuardedAppend)$' .
go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
```

[Verificación](agents/verification.md) · [Reproducir las mediciones](agents/verification.md#hosted-benchmarks) · [Protección de paquetes](protection.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
