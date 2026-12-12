// Package control serves one line per local Unix connection. The socket
// lives inside a harness-owned directory and is accessible only to its UID.
package control

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
)

func Listen(ctx context.Context, path string, command func(string) (string, error)) (net.Listener, error) {
	if path == "" {
		return nil, errors.New("missing control socket path")
	}
	if st, e := os.Lstat(path); e == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("refusing to replace non-socket %s", path)
		}
		c, err := net.DialTimeout("unix", path, 100*time.Millisecond)
		if err == nil {
			c.Close()
			return nil, fmt.Errorf("control socket is in use")
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			return nil, err
		}
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	}
	l, e := net.Listen("unix", path)
	if e != nil {
		return nil, e
	}
	if e = os.Chmod(path, 0600); e != nil {
		l.Close()
		return nil, e
	}
	go func() {
		stop := context.AfterFunc(ctx, func() { l.Close() })
		defer stop()
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				c.SetDeadline(time.Now().Add(10 * time.Second))
				b, e := bufio.NewReader(io.LimitReader(c, 4096)).ReadString('\n')
				if e != nil && e != io.EOF {
					return
				}
				out, e := command(strings.TrimSpace(b))
				if e != nil {
					fmt.Fprintln(c, "ERR", e)
					return
				}
				if out == "" {
					fmt.Fprintln(c, "OK")
				} else {
					fmt.Fprintln(c, "OK", out)
				}
			}()
		}
	}()
	return l, nil
}
