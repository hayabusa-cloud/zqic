// ©Hayabusa Cloud Co., Ltd. 2026. All rights reserved.
// Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package zqic_test

import (
	"context"
	"fmt"

	"code.hybscloud.com/iox"
	"code.hybscloud.com/sock"
	"code.hybscloud.com/urex"
	"code.hybscloud.com/uring"
	"code.hybscloud.com/zqic"
)

func ExampleService_BindFD() {
	svc, err := zqic.NewService(zqic.ServiceConfig{
		EndpointConfig: zqic.EndpointConfig{Capacity: 1, LocalCIDLength: 8},
		Receives:       1,
		MaxPacket:      1200,
	})
	if err != nil {
		panic(err)
	}
	opts := urex.DefaultRuntimeOptions()
	opts.Options = []func(*uring.Options){func(ring *uring.Options) {
		ring.Entries = uring.EntriesPico
		ring.ReadBufferNum = 2 * ring.Entries
		ring.LockedBufferMem = uring.BufferSizeLarge
	}}
	rt, err := urex.NewRuntime(urex.Apply(urex.NoopHandler{}, svc.Middleware()), opts)
	if err != nil {
		panic(err)
	}
	defer func() {
		if err := rt.Shutdown(); err != nil {
			panic(err)
		}
	}()

	socket, err := sock.NewNetUDPSocket(false)
	if err != nil {
		panic(err)
	}
	if err := socket.Bind(sock.NewSockaddrInet4([4]byte{127, 0, 0, 1}, 0)); err != nil {
		_ = socket.Close()
		panic(err)
	}
	if err := svc.BindFD(socket.FD().Raw()); err != nil {
		_ = socket.Close()
		panic(err)
	}
	// The service owns the descriptor. Runtime shutdown closes it.
	if err := rt.Start(context.Background()); err != nil {
		panic(err)
	}
	if err := rt.Poll(); err != nil && !iox.IsWouldBlock(err) {
		panic(err)
	}
	addr := svc.LocalAddr()
	fmt.Println("bound address:", addr.Addr().Unmap())
	fmt.Println("port assigned:", addr.Port() != 0)

	// Output:
	// bound address: 127.0.0.1
	// port assigned: true
}
