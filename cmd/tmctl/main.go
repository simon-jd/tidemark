// tmctl is a one-command client. JSON uses protobuf's canonical byte encoding.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/simon-jd/tidemark/client"
	"github.com/simon-jd/tidemark/internal/control"
	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const usage = `tmctl [--endpoints host:port,...] [--timeout 10s] COMMAND
  get KEY [END]       put KEY VALUE [LEASE-ID]       del KEY [END]
  txn JSON|-|@FILE    lease grant DURATION          lease keepalive|revoke ID
  status              members                       transfer-leader ID
  snapshot              watch [START-REVISION]
  --admin-socket PATH member add-learner|promote|remove ID

Use '-' for stdin. Transaction byte fields (including keys) are base64.
Ranges exclude END. Lease keepalive sends one renewal. Status and snapshot
target the first available seed. Other commands follow the leader.`

func main() {
	endpoints := flag.String("endpoints", "127.0.0.1:26830", "comma-separated gRPC endpoints")
	timeout := flag.Duration("timeout", 10*time.Second, "total timeout including retries")
	flag.Usage = func() { fmt.Fprintln(os.Stderr, usage) }
	admin := flag.String("admin-socket", "", "private member control socket on the local leader")
	flag.Parse()
	if *admin != "" {
		a := flag.Args()
		if len(a) != 3 || a[0] != "member" {
			flag.Usage()
			os.Exit(1)
		}
		if _, e := number(a[2]); e != nil {
			fmt.Fprintln(os.Stderr, e)
			os.Exit(1)
		}
		if a[1] != "add-learner" && a[1] != "promote" && a[1] != "remove" {
			flag.Usage()
			os.Exit(1)
		}
		result, e := control.Send(*admin, a[1]+" "+a[2])
		if e != nil {
			fmt.Fprintln(os.Stderr, e)
			os.Exit(1)
		}
		fmt.Println(result)
		return
	}
	if e := run(*endpoints, *timeout, flag.Args()); e != nil {
		fmt.Fprintln(os.Stderr, "tmctl:", e)
		os.Exit(1)
	}
}
func run(seeds string, timeout time.Duration, args []string) error {
	c, e := client.New(client.Options{Endpoints: strings.Split(seeds, ",")})
	if e != nil {
		return e
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if len(args) > 0 && args[0] == "watch" {
		if len(args) > 2 {
			return errors.New(usage)
		}
		var from uint64
		if len(args) == 2 {
			from, e = strconv.ParseUint(args[1], 10, 64)
			if e != nil {
				return e
			}
		}
		stream, e := c.Watch(ctx, from)
		if e != nil {
			return e
		}
		for {
			entry, e := stream.Recv()
			if e != nil {
				return e
			}
			b, e := protojson.Marshal(entry)
			if e != nil {
				return e
			}
			fmt.Println(string(b))
		}
	}
	res, e := command(ctx, c, args)
	if e != nil {
		return e
	}
	b, e := (protojson.MarshalOptions{Indent: "  ", UseProtoNames: true, EmitDefaultValues: true}).Marshal(res)
	if e != nil {
		return e
	}
	fmt.Println(string(b))
	return nil
}
func parseTxn(source string) (*pb.TxnRequest, error) {
	data := []byte(source)
	var e error
	switch {
	case source == "-":
		data, e = io.ReadAll(io.LimitReader(os.Stdin, 64<<20))
	case strings.HasPrefix(source, "@"):
		data, e = os.ReadFile(source[1:])
	}
	if e != nil {
		return nil, e
	}
	q := new(pb.TxnRequest)
	if e = protojson.Unmarshal(data, q); e != nil {
		return nil, e
	}
	if q.Session != nil {
		return nil, errors.New("omit session, tmctl allocates its own sequence")
	}
	return q, nil
}
func number(s string) (uint64, error) {
	id, e := strconv.ParseUint(s, 10, 64)
	if e != nil || id == 0 {
		return 0, fmt.Errorf("invalid id %q", s)
	}
	return id, nil
}
func command(ctx context.Context, c *client.Client, a []string) (proto.Message, error) {
	if len(a) == 0 {
		return nil, errors.New(usage)
	}
	switch a[0] {
	case "get", "del":
		if len(a) != 2 && len(a) != 3 {
			break
		}
		var end []byte
		if len(a) == 3 {
			end = []byte(a[2])
		}
		if a[0] == "get" {
			return c.Range(ctx, &pb.RangeRequest{Key: []byte(a[1]), RangeEnd: end})
		}
		return c.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte(a[1]), RangeEnd: end})
	case "put":
		if len(a) != 3 && len(a) != 4 {
			break
		}
		q := &pb.PutRequest{Key: []byte(a[1]), Value: []byte(a[2])}
		if len(a) == 4 {
			id, e := number(a[3])
			if e != nil {
				return nil, e
			}
			q.Lease = id
		}
		return c.Put(ctx, q)
	case "txn":
		if len(a) != 2 {
			break
		}
		q, e := parseTxn(a[1])
		if e != nil {
			return nil, e
		}
		return c.Txn(ctx, q)
	case "lease":
		if len(a) != 3 {
			break
		}
		if a[1] == "grant" {
			d, e := time.ParseDuration(a[2])
			if e != nil || d < time.Millisecond {
				return nil, errors.New("expected duration of at least 1ms")
			}
			return c.LeaseGrant(ctx, uint64(d.Milliseconds()))
		}
		id, e := number(a[2])
		if e != nil {
			return nil, e
		}
		if a[1] == "keepalive" {
			return c.KeepAlive(ctx, id)
		}
		if a[1] == "revoke" {
			return c.LeaseRevoke(ctx, id)
		}
	case "status":
		if len(a) == 1 {
			return c.Status(ctx)
		}
	case "members":
		if len(a) == 1 {
			return c.Members(ctx)
		}
	case "transfer-leader":
		if len(a) == 2 {
			id, e := number(a[1])
			if e != nil {
				return nil, e
			}
			return c.TransferLeader(ctx, id)
		}
	case "snapshot":
		if len(a) == 1 {
			return c.Snapshot(ctx)
		}
	}
	return nil, errors.New(usage)
}
