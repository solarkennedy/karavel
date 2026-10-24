// fakecri serves the Container Runtime Interface from upstream's in-memory
// fake (k8s.io/cri-client/pkg/fake), so a stock kubelet can run against the
// Karavel gateway on a machine with no container runtime. Pods "run"
// instantly and report Running; nothing is executed.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/cri-client/pkg/fake"
)

func main() {
	endpoint := flag.String("endpoint", "unix:///tmp/karavel-fakecri.sock", "CRI endpoint to serve")
	flag.Parse()
	rt := fake.NewFakeRemoteRuntime()
	// kubelet >= 1.37 refuses to start a container whose image reports no
	// id or size; the upstream fake's size defaults to zero.
	rt.ImageService.FakeImageSize = 1 << 20
	if err := rt.Start(*endpoint); err != nil {
		fmt.Fprintln(os.Stderr, "start:", err)
		os.Exit(1)
	}
	fmt.Println("fake CRI serving", *endpoint)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	rt.Stop()
}
