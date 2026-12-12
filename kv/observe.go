package kv

import (
	"bytes"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
)

// Change is the net effect on a key in one committed revision. Nil Value
// denotes deletion. Observers must treat the key and value as immutable.
type Change struct {
	Key   []byte
	Value *pb.KeyValue
}

// note only stages notifications. Apply publishes the whole revision after
// a successful atomic engine batch. An operation rejected in the compare
// phase or a deduplicated reply cannot generate an extra notification.
func (m *Machine) note(k []byte, value *pb.KeyValue) {
	if m.opts.Observe != nil {
		m.changes = append(m.changes, Change{bytes.Clone(k), value})
	}
}
