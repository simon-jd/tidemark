package server

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	pb "github.com/simon-jd/tidemark/proto/tidemark/v1"
	"github.com/simon-jd/tidemark/raft"
)

// Admin's zero value is ready to bind to one running local server. The
// configured peer map is the upper bound on routable IDs. Membership may
// change while the transport continues to know those fixed addresses.
type Admin struct{ owner atomic.Pointer[node] }

func (a *Admin) Change(ctx context.Context, change raft.ConfigChange) error {
	n := a.owner.Load()
	if n == nil {
		return errors.New("node is not ready")
	}
	_, e := submit[struct{}](n, ctx, change)
	return e
}
func (c Config) voters() []uint64 {
	return slices.DeleteFunc(c.ids(), func(id uint64) bool { return slices.Contains(c.Learners, id) })
}
func (n *node) members() *pb.MemberListResponse {
	voters, learners := n.core.Members()
	active := append(voters, learners...)
	slices.Sort(active)
	out := &pb.MemberListResponse{Leader: n.core.Status().Leader}
	for _, id := range active {
		out.Members = append(out.Members, &pb.Member{Id: id, Endpoint: n.config.Peers[id], Learner: slices.Contains(learners, id)})
	}
	return out
}
func (n *node) change(q *call, change raft.ConfigChange) {
	if n.config.Peers[change.ID] == "" {
		q.reply(nil, raft.ErrInvalidPeer)
		return
	}
	e := n.core.ProposeConfigChange(change)
	if errors.Is(e, raft.ErrConfigUnchanged) {
		q.reply(&struct{}{}, nil)
		return
	}
	if e != nil {
		q.reply(nil, e)
		return
	}
	st := n.core.Status()
	n.proposals[st.LastIndex] = proposal{st.Term, q}
}
