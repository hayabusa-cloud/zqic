# zqic

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zqic.svg)](https://pkg.go.dev/code.hybscloud.com/zqic)
[![CI](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml/badge.svg?branch=main&event=push)](https://github.com/hayabusa-cloud/zqic/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zqic/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zqic/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zqic)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

QUIC v1 en Go con [urex](https://pkg.go.dev/code.hybscloud.com/urex) e `io_uring` en Linux.

## Descripción general

`zqic` implementa el transporte QUIC v1 para clientes y servidores escritos en Go. Una misma conexión puede transportar flujos de bytes fiables y tramas DATAGRAM de QUIC sin garantía de entrega. En Linux, el bucle de eventos de urex gestiona la negociación TLS, la E/S de UDP y los temporizadores del protocolo.

Por ejemplo, un servidor de telemetría puede confirmar una suscripción por un flujo y enviar cada medición en tiempo real en una trama DATAGRAM. Si la suscripción caduca a mitad de la respuesta, el servidor puede interrumpir la escritura. El cliente aún puede recibir los bytes que el escritor ya ha aceptado.

El servidor usa el número de bytes aceptados para localizar la parte pendiente y el estado de la suscripción para decidir si debe enviarla. Por su parte, el cliente determina si la respuesta está completa a partir del prefijo de longitud. Este **razonamiento local** permite a los desarrolladores y a los [agentes de programación con IA](AGENTS.md) implementar y probar cada extremo según el formato de mensaje acordado sin seguir la ejecución de las funciones de retorno del otro.

## Instalación

```sh
go get code.hybscloud.com/zqic
```

Usa Go 1.27 o posterior. El servicio requiere Linux 6.18 o posterior con `io_uring` habilitado en amd64, arm64, riscv64 o loong64. La compilación predeterminada para arm64 requiere FEAT_LSE2.

Cada anillo registra por defecto 64 MiB de búferes. Para dejar espacio para las colas del núcleo, calcula `RLIMIT_MEMLOCK` a partir de una estimación de 80 MiB por anillo con la configuración predeterminada. Incluye todos los anillos que se ejecuten con la misma cuenta. Consulta los [ejemplos de cálculo de urex](https://github.com/hayabusa-cloud/urex/blob/v0.3.0/docs/performance.md#locked-memory).

## Ejecutar un servidor con urex

Desde la raíz del repositorio, prueba [un cliente y un servidor en la interfaz de bucle local](service_opening_linux_test.go). La prueba genera sus propios certificados. Al igual que el servidor del ejemplo, usa [`PrepareOpening`](transport.md#opening-a-connection), que devuelve un error si está activado el modo FIPS 140 de Go.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestServiceDirectOpening$' .
```

Tanto `udp4` como `udp6` deben mostrar `PASS`. En ambos casos, los dos extremos se autentican mutuamente, intercambian tramas DATAGRAM y transmiten `"ordered"` por un flujo.

Cada `Service` comparte un socket UDP entre varias conexiones. Una sola goroutine ejecuta el bucle de eventos de urex y gestiona la negociación TLS 1.3, el envío y la recepción de paquetes, los plazos y las funciones de retorno. Llama a todos los métodos del servicio, incluido `Wake`, desde esa goroutine. Si una función de retorno se bloquea, retrasa todas las conexiones del bucle.

Para empezar, configura un servidor que acepte una conexión en `127.0.0.1:4433`, muestre el protocolo de aplicación negociado y termine. Los dos bloques de código forman el cuerpo de `func serve(ctx context.Context, cert tls.Certificate) error`. Pasa un certificado ECDSA o Ed25519 con su clave privada.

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

Después de vincular el socket, llama a `PrepareOpening` una vez por cada conexión entrante. Si `Accept` tiene éxito, el servicio reserva una plaza para la conexión y se hace cargo de `opening`. Si `Accept` falla, puedes volver a intentarlo con el mismo `opening` o cerrarlo. El bucle de eventos gestiona la negociación TLS durante la ejecución de `rt.Run`.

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

Si la conexión ya está autenticada, puedes incorporarla al servicio con [`Adopt`](transport.md#adopting-an-established-connection).

### Atender a varios clientes

En este ejemplo, `rt.Stop()` solicita que se detenga todo el entorno de ejecución. Cuando termina la función de retorno, `rt.Run` inicia el cierre. Para atender a varios clientes, mantén el bucle en marcha y llama a `PrepareOpening` antes de cada `Accept`. Al fijar `Capacity`, cuenta tanto las aceptaciones pendientes como las conexiones activas.

Usa la referencia `ConnRef` que recibe `OnError` para tratar cada fallo de negociación por separado. Una referencia con valor cero indica un error irrecuperable del servicio UDP. Durante el [cierre normal](transport.md#closing-a-connection-or-the-service), el servicio notifica `urex.ErrClosed` para cada solicitud de conexión pendiente junto con su referencia.

## Escribir una respuesta cuando se llena el búfer

Una vez completada la negociación, el servidor de telemetría puede confirmar una suscripción existente. En `OnEstablished`, sustituye `rt.Stop()` por `flight, ok := ref.Flight()`. Si `ok` vale `true`, llama a `openReply(flight)` para abrir un flujo unidireccional.

El siguiente bloque contiene el cuerpo de `func openReply(flight *zqic.ApplicationFlight) (zqic.StreamWriter, error)`.

```go
stream, err := flight.OpenUniStream()
if err != nil {
	return zqic.StreamWriter{}, err
}
return flight.StreamWriter(stream.ID)
```

Para que el cliente pueda reconocer una respuesta completa, el servidor antepone a los dos bytes de `"ok"` la longitud de la carga útil, codificada en cuatro bytes en orden big-endian.

Como la suscripción puede caducar entre dos escrituras, el servidor pasa dos funciones de retorno a `Service.Append`. Antes de cada intento de escritura, `grant` consulta `msg.allowed`. Al finalizar la solicitud, `done` registra el total de bytes aceptados y el error final. También cierra el lado de escritura del flujo si la escritura se completa o la aplicación revoca el permiso.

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

Para enviar la respuesta, usa el escritor `w` que devuelve `openReply`. En el bucle de eventos, crea `msg := &reply{allowed: true}` y comprueba el error que devuelve `msg.send(svc, w)`.

Si `Append` devuelve `nil`, la solicitud está en la cola y el servicio se encarga de los reintentos. Conserva `data` sin cambios hasta que se ejecute `done`. Si `Append` devuelve un error, la solicitud sigue a tu cargo y el servicio no llamará a `done`.

### Cómo se reanuda una escritura sujeta a autorización

En cada [intento de escritura](service_write_linux.go), el servicio usa [kont](https://pkg.go.dev/code.hybscloud.com/kont) para describir la operación y [takt](https://pkg.go.dev/code.hybscloud.com/takt) para ejecutarla en la goroutine que controla urex.

Por ejemplo, si `OpeningConfig.StreamSendBufferSize` vale `4`, en el búfer solo cabe la cabecera. La primera escritura interna devuelve `(4, iox.ErrWouldBlock)`.

Este resultado de [iox](https://pkg.go.dev/code.hybscloud.com/iox) indica a la vez cuánto se ha escrito y que el búfer está lleno. El servicio registra el total acumulado de bytes aceptados en un estado residual de [tempo](https://pkg.go.dev/code.hybscloud.com/tempo). Esa cifra determina **dónde reanudar la escritura**. Aunque QUIC retransmita la cabecera, la siguiente escritura empieza en `data[4:]`.

Un acuse de recibo (ACK) puede liberar espacio en el búfer para los dos bytes pendientes. El estado de la suscripción sigue determinando **si se puede seguir escribiendo**. Antes de cada reintento, el servicio llama al predicado `grant` de tipo [`cove.Req`](https://pkg.go.dev/code.hybscloud.com/cove#Req) en el mismo bucle de eventos.

| Evento tras escribir la cabecera | Llamada al finalizar | Datos aceptados localmente |
| --- | --- | --- |
| Un ACK libera espacio mientras la suscripción sigue activa. | `done(6, nil)` | Cabecera y `"ok"` |
| La suscripción caduca antes de la siguiente escritura. | `done(4, zqic.ErrAppendDenied)` | Solo la cabecera |

Cuando caduque la suscripción, asigna `false` a `msg.allowed` en el bucle de eventos y comprueba el resultado de `svc.Wake()`. Si la llamada tiene éxito, el servicio programa una comprobación de todos los permisos de escritura pendientes, incluso si el socket está inactivo.

Para verificar un cambio en la política de caducidad, prueba ambos valores de `msg.allowed` después de escribir la cabecera y compara los argumentos de `done` con los dos resultados de la tabla.

En ambos casos, `w.CloseWrite()` solicita el envío de FIN en el desplazamiento `n`, el recuento total de bytes que se pasa a `done`. Usar un flujo nuevo para la siguiente respuesta evita que sus bytes completen un mensaje truncado.

## Leer un mensaje con prefijo de longitud

Incluso después de que el servidor ejecute `done(6, nil)`, es posible que la aplicación cliente aún no haya leído un solo byte. QUIC entrega los bytes de cada flujo en orden, por lo que el cliente puede leer primero el prefijo de longitud y luego decodificar la carga útil.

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

Si `Readable(4)` devuelve `iox.ErrWouldBlock`, cede el control al bucle de eventos. Vuelve a llamar a `readLength` en `OnReadable` cuando se complete la cabecera o termine el flujo. La espera no concede crédito adicional de recepción. Tanto el flujo como la conexión necesitan crédito para al menos cuatro bytes.

Por ejemplo, si el flujo termina tras los tres primeros bytes de la cabecera, `readLength` devuelve `io.EOF` sin consumirlos. Usa `Peek` para examinar esos bytes y `Consume(3)` para liberarlos. A continuación, descarta el mensaje incompleto.

Una vez leída la cabecera, guarda para cada flujo el número de bytes que faltan de la carga útil (`2` en este caso). Llama a `Peek` de inmediato porque los datos podrían estar ya disponibles. De los segmentos de solo lectura que presta el lector, decodifica o copia solo los bytes del mensaje actual. Libera los bytes procesados con `Consume(n)`.

[Lee hasta el final del flujo](transport.md#receive-grants-and-stream-retirement). Si recibes `iox.ErrWouldBlock`, guarda el número de bytes pendientes y reanuda la lectura en `OnReadable`. Si recibes `io.EOF` antes de completar la carga útil, descarta el mensaje incompleto.

Si el cliente usa [sess](https://pkg.go.dev/code.hybscloud.com/sess), cada respuesta corresponde a una sola [operación de recepción](agents/host/retries.md#deliver-a-typed-result). Mantenla pendiente hasta que la aplicación decodifique el valor completo y reanúdala una sola vez con `"ok"`. Si el flujo termina antes de tiempo, descarta la operación pendiente e inicia otra para el siguiente flujo.

### Qué puede deducir el cliente

El cliente puede recibir FIN antes de que le lleguen todos los bytes del flujo. Supón que el cliente ha consumido los cuatro bytes de la cabecera y ha recibido FIN, pero aún no ha llegado ninguno de los dos bytes de la carga útil. El desplazamiento final permite distinguir una respuesta truncada de una entrega pendiente.

| `r.FinalSize()` | Error de `r.Peek()` | Acción del cliente |
| --- | --- | --- |
| `(4, true)` | `io.EOF` | El flujo terminó justo después de la cabecera. Descarta la respuesta incompleta. |
| `(6, true)` | `iox.ErrWouldBlock` | Faltan dos bytes. Reanuda la lectura en `OnReadable`. |

Al decodificar `"ok"`, el cliente sabe que el servidor confirmó la suscripción. Para entonces, la suscripción puede haber caducado. Si el cliente debe comprobar su vigencia al usarla, incluye la hora de caducidad en la respuesta y especifica cómo tener en cuenta el desfase entre los relojes.

## Limitar el número de flujos simultáneos

En este ejemplo, el servidor abre un flujo unidireccional para cada respuesta. El cliente fija el límite de flujos entrantes, por lo que el servidor puede tener que esperar antes de abrir el siguiente.

### Flujos salientes

Si `OpenUniStream` devuelve `zqic.ErrStreamLimit`, llama a [`flight.StreamAvailable(zqic.StreamUni, wake)`](transport.md#waiting-for-a-stream). Si devuelve `nil`, reintenta la apertura de inmediato. Si devuelve `iox.ErrWouldBlock`, reinténtala en `wake` cuando el otro extremo aumente el límite. La espera no reserva ningún identificador de flujo.

### Flujos entrantes

Por ejemplo, el cliente puede admitir un solo flujo unidireccional a la vez. Empieza con `p := zqic.DefaultTransportParams()`. Deja `InitialMaxStreamsUni` en cero y asigna al menos cuatro bytes a cada límite, `InitialMaxStreamDataUni` e `InitialMaxData`, para recibir la cabecera. Pasa `&p` en `OpeningConfig.Params`.

A continuación, llama a [`flight.SetPeerStreamWindow(zqic.StreamUni, 1)`](transport.md#limiting-incoming-streams) en `OnEstablished`. Retener el último byte tras recibir FIN retrasa la apertura del siguiente flujo. Reducir la ventana conserva el crédito ya concedido.

## Enviar un DATAGRAM

El servidor puede enviar las mediciones en tiempo real por la misma conexión sin abrir más flujos. Si solo interesa la medición más reciente, envía cada muestra en un único DATAGRAM de QUIC. Cada DATAGRAM conserva los límites del mensaje, por lo que la aplicación puede omitir el prefijo de longitud. QUIC no retransmite los DATAGRAM perdidos.

- Para recibirlos, asigna un valor positivo a `MaxDatagramFrameSize` en `OpeningConfig.Params`. Al especificar `Params` sustituyes los valores predeterminados de apertura, así que configura también los límites de flujos y bytes.
- Antes de enviar uno, ejecuta `limit, ok := flight.MaxDatagramPayload()`. Si `ok` vale `true` y se cumple `len(data) <= limit`, llama a `flight.QueueDatagram(data)`. Si la operación tiene éxito, la cola ya contiene una copia y puedes reutilizar el búfer de inmediato.

## Reintentar un envío bloqueado

Si una escritura en un flujo o el envío de un DATAGRAM devuelve `iox.ErrWouldBlock`, comprueba primero cuántos datos se han aceptado. Por ejemplo, si `w.Write(data)` devuelve `(4, iox.ErrWouldBlock)`, puedes reutilizar los cuatro primeros bytes del búfer y debes conservar `data[4:]` para `OnWritable`.

| Llamada | Resultado local | Reintento |
| --- | --- | --- |
| [`w.Write(data)`](transport.md#resuming-a-write-with-iox) | El escritor copió los primeros `n` bytes. | Escribe solo `data[n:]` en la función de retorno `OnWritable` que hayas configurado. |
| [`svc.Append(w, data, grant, done)`](transport.md#guarded-stream-writes) | El escritor estaba ocupado o la cola estaba llena. La solicitud no entró en la cola. | Si `w` está ocupado, vuelve a enviar la solicitud completa desde `done` de la operación anterior. Si la cola está llena, espera a que se libere una plaza al terminar otra solicitud. |
| [`flight.QueueDatagram(data)`](transport.md#unreliable-datagrams) | La cola estaba llena y no se copió ningún byte. Al liberarse un espacio, no se ejecuta ninguna función de retorno. | Envía la siguiente muestra o vuelve a enviar la muestra completa en el bucle de eventos cuando venza un temporizador o se produzca otro evento de la aplicación. |

Solo una llamada a `Write` o `Writable` que se queda sin espacio solicita `OnWritable`. Una vez que `Append` acepta la solicitud, el servicio gestiona los reintentos y conserva las esperas pendientes. Consulta [quién reintenta cada operación](agents/host/retries.md).

## Ejecutar los ejemplos y las pruebas

Para verificar estos comportamientos, ejecuta las siguientes comprobaciones desde la raíz del repositorio. El [índice del código Go](agents/source.md) enlaza cada operación con su implementación.

1. Ejecuta el [ejemplo del socket](example_linux_test.go) y las pruebas de escritura con permisos. `TestServiceFramedAppend` comprueba que el destinatario recibe solo la cabecera en el primer flujo y la respuesta completa en el siguiente.
2. Comprueba [la autenticación TLS mutua, los flujos y los DATAGRAM](service_opening_linux_test.go) sobre IPv4 e IPv6.
3. Comprueba el [crédito para abrir flujos](service_linux_test.go) cuando el socket está inactivo y cuando el lector retiene el último byte.
4. Comprueba el cierre y los límites de envío de operaciones al kernel. En `TestServiceRuntimeStopAfterAppend`, la función de retorno detiene el entorno de ejecución después de que el escritor acepte cuatro bytes. El otro extremo no recibe ninguno.

```sh
GOWORK=off go test -v -count=1 -timeout=120s -run '^(ExampleService_BindFD|TestService(GuardedAppend|FramedAppend|AppendWritable))$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(DirectOpening|OpeningProtocolMismatch)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(StreamAvailableFromIdle|PeerStreamWindow)$' .
GOWORK=off go test -v -count=1 -timeout=120s -run '^TestService(RuntimeStopAfterAppend|OpeningShutdown|SubmissionCapacity)$' .
```

[Verificación](agents/verification.md) · [Pruebas de rendimiento](agents/verification.md#hosted-benchmarks) · [Protección de paquetes](protection.md) · [HTTP/3](http3.md) · [MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
