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
	return ListenAfter(ctx, path, command, nil)
}

// ListenAfter invokes after when a reply has been written and the socket
// closed, allowing a simulated shutdown to acknowledge its control command.
func ListenAfter(ctx context.Context, path string, command func(string) (string, error), after func(string, error)) (net.Listener, error) {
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
				line := strings.TrimSpace(b)
				out, e := command(line)
				if after != nil {
					defer func() { c.Close(); after(line, e) }()
				}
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

func Send(socket, command string) (string, error) {
	c, e := net.DialTimeout("unix", socket, 2*time.Second)
	if e != nil {
		return "", e
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(5 * time.Second))
	if _, e = fmt.Fprintln(c, command); e != nil {
		return "", e
	}
	b, e := io.ReadAll(io.LimitReader(c, 65536))
	if e != nil {
		return "", e
	}
	msg := strings.TrimSpace(string(b))
	if !strings.HasPrefix(msg, "OK") {
		return msg, fmt.Errorf("control %q: %q", command, msg)
	}
	return msg, nil
}
