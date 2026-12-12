package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/simon-jd/tidemark/faultproxy"
	"github.com/simon-jd/tidemark/internal/control"
)

func main() {
	if e := run(); e != nil {
		fmt.Fprintln(os.Stderr, "faultproxy:", e)
		os.Exit(1)
	}
}
func run() error {
	listen := flag.String("listen", "", "loopback address to bind")
	target := flag.String("target", "", "destination host:port")
	socket := flag.String("control", "", "Unix control socket")
	seed := flag.Int64("seed", 1, "seed for probabilistic drops")
	raw := flag.Bool("raw", false, "forward arbitrary TCP instead of plaintext gRPC")
	flag.Parse()
	if *listen == "" || *target == "" || *socket == "" {
		return errors.New("set listen, target and control")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	l, e := net.Listen("tcp", *listen)
	if e != nil {
		return e
	}
	defer l.Close()
	p := faultproxy.New(*target, *seed)
	p.Raw = *raw
	ctl, e := control.Listen(ctx, *socket, p.Command)
	if e != nil {
		return e
	}
	defer ctl.Close()
	return p.Serve(ctx, l)
}
