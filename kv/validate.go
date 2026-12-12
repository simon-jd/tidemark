package kv

import (
	"bytes"
	"errors"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"google.golang.org/protobuf/proto"
)

func (m *Machine) bounds(k, end []byte) error {
	if len(k) == 0 || len(k) > m.opts.MaxKeyBytes || len(end) > m.opts.MaxKeyBytes {
		return errors.New("invalid key length")
	}
	if len(end) > 0 && !unbounded(end) && bytes.Compare(k, end) >= 0 {
		return errors.New("invalid range bounds")
	}
	return nil
}
func unbounded(k []byte) bool { return len(k) == 1 && k[0] == 0 }
func (m *Machine) Validate(c *pb.Command) error {
	if proto.Size(c) > m.opts.MaxEntryBytes {
		return errors.New("entry too large")
	}
	if c.GetRegisterSession() != nil {
		return nil
	}
	t := c.GetTxn()
	if t == nil {
		return errors.New("unknown command")
	}
	for _, cmp := range t.Compare {
		if cmp == nil || cmp.Target < pb.CompareTarget_MOD || cmp.Target > pb.CompareTarget_EXISTS || cmp.Result < pb.CompareResult_EQUAL || cmp.Result > pb.CompareResult_GREATER || len(cmp.Value) > m.opts.MaxValueBytes {
			return errors.New("invalid comparison")
		}
		if e := m.bounds(cmp.Key, nil); e != nil {
			return e
		}
	}
	for _, branch := range [][]*pb.RequestOp{t.Success, t.Failure} {
		for _, op := range branch {
			var k, end []byte
			switch {
			case op.GetPut() != nil:
				p := op.GetPut()
				if len(p.Value) > m.opts.MaxValueBytes {
					return errors.New("value too large")
				}
				k = p.Key
			case op.GetDeleteRange() != nil:
				k, end = op.GetDeleteRange().Key, op.GetDeleteRange().RangeEnd
			case op.GetRange() != nil:
				k, end = op.GetRange().Key, op.GetRange().RangeEnd
			default:
				return errors.New("empty transaction operation")
			}
			if e := m.bounds(k, end); e != nil {
				return e
			}
		}
	}
	return nil
}
