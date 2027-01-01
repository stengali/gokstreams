package gokstreams

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

const subtopology = "0"

// group speaks the KIP-1071 heartbeat: tell the broker we are alive and which
// partitions we hold, and hear which ones we should hold.
type group struct {
	cl  *kgo.Client
	cfg *Config
	id  string

	// mu is held for a whole heartbeat and for a whole offset commit, so a
	// commit never carries an epoch that a heartbeat is replacing.
	mu                    sync.Mutex
	epoch                 int32
	owned                 []int32
	tellAll               bool // owned changed since the last heartbeat
	target                []int32
	targetNo              int     // increases when target or copies change
	copies                []int32 // whose state we should keep a copy of
	warmups               []int32 // the same, as we are to take them over soon
	ownCopies, ownWarmups []int32
	offsets               map[int32]int64 // how far the copies are
	told                  time.Time       // when we last said that
	tellEvery             time.Duration
	err                   error
	interval              time.Duration

	endpointNo int32 // version of what we know about who has what

	wake chan struct{} // heartbeat now
}

func newGroup(cl *kgo.Client, cfg *Config) *group {
	return &group{cl: cl, cfg: cfg, id: uuid(), interval: time.Second, offsets: map[int32]int64{}, wake: make(chan struct{}, 1)}
}

// coordinate sends a request to the group's coordinator, retrying while the
// coordinator moves. Only for requests that are safe to repeat.
func (g *group) coordinate(ctx context.Context, req kmsg.Request, code func(kmsg.Response) int16) (kmsg.Response, error) {
	for {
		resp, err := g.toCoordinator(ctx, req)
		if err == nil {
			if err = kerr.ErrorForCode(code(resp)); err == nil || !kerr.IsRetriable(err) {
				return resp, err
			}
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%T: %w (last error: %v)", req, ctx.Err(), err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (g *group) toCoordinator(ctx context.Context, req kmsg.Request) (kmsg.Response, error) {
	f := kmsg.NewPtrFindCoordinatorRequest()
	f.CoordinatorType = 0
	f.CoordinatorKey = g.cfg.App
	f.CoordinatorKeys = []string{g.cfg.App}
	resp, err := f.RequestWith(ctx, g.cl)
	if err != nil {
		return nil, err
	}
	node, code := resp.NodeID, resp.ErrorCode
	if len(resp.Coordinators) == 1 {
		node, code = resp.Coordinators[0].NodeID, resp.Coordinators[0].ErrorCode
	}
	if err := kerr.ErrorForCode(code); err != nil {
		return nil, err
	}
	return g.cl.Broker(int(node)).Request(ctx, req)
}

func (g *group) heartbeat(ctx context.Context) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	req := kmsg.NewPtrStreamsGroupHeartbeatRequest()
	req.Group, req.MemberID, req.MemberEpoch = g.cfg.App, g.id, g.epoch
	if g.epoch == 0 {
		req.RebalanceTimeoutMillis = 30_000
		req.ProcessID = &g.cfg.app.id
		req.UserEndpoint = g.cfg.endpoint
		sub := kmsg.NewStreamsGroupHeartbeatRequestTopologySubtopology()
		sub.SubtopologyID = subtopology
		sub.SourceTopics = slices.Sorted(slices.Values(g.cfg.Inputs))
		for _, s := range slices.Sorted(slices.Values(g.cfg.Stores)) {
			ti := kmsg.NewTopicInfo() // the broker creates it if it is missing
			ti.Topic = g.cfg.changelog(s)
			c := kmsg.NewTopicInfoConfig()
			c.Key, c.Value = "cleanup.policy", "compact"
			ti.Configs = append(ti.Configs, c)
			sub.StateChangelogTopics = append(sub.StateChangelogTopics, ti)
		}
		for _, name := range slices.Sorted(maps.Keys(g.cfg.Regroup)) {
			ti := kmsg.NewTopicInfo() // created with as many partitions as the inputs
			ti.Topic = RegroupTopic(g.cfg.App, name)
			for _, kv := range [][2]string{{"cleanup.policy", "delete"}, {"retention.ms", "-1"}, {"retention.bytes", "-1"}} {
				c := kmsg.NewTopicInfoConfig()
				c.Key, c.Value = kv[0], kv[1]
				ti.Configs = append(ti.Configs, c)
			}
			sub.RepartitionSourceTopics = append(sub.RepartitionSourceTopics, ti)
			sub.RepartitionSinkTopics = append(sub.RepartitionSinkTopics, ti.Topic)
		}
		topo := kmsg.NewStreamsGroupHeartbeatRequestTopology()
		topo.Subtopologies = append(topo.Subtopologies, sub)
		req.Topology = &topo
	}
	req.EndpointInformationEpoch = g.endpointNo
	if g.epoch == 0 || g.tellAll {
		req.ActiveTasks = taskIDs(g.owned)
		req.StandbyTasks, req.WarmupTasks = taskIDs(g.ownCopies), taskIDs(g.ownWarmups)
	}
	if len(g.offsets) > 0 && time.Since(g.told) >= max(g.tellEvery, time.Second) {
		g.told = time.Now()
		for p, o := range g.offsets {
			to := kmsg.NewTaskOffset()
			to.SubtopologyID, to.Partition, to.Offset = subtopology, p, o
			req.TaskOffsets = append(req.TaskOffsets, to)
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	raw, err := g.coordinate(ctx, req, func(r kmsg.Response) int16 { return r.(*kmsg.StreamsGroupHeartbeatResponse).ErrorCode })
	if err != nil {
		if r, ok := raw.(*kmsg.StreamsGroupHeartbeatResponse); ok && r.ErrorMessage != nil {
			err = fmt.Errorf("%w: %s", err, *r.ErrorMessage)
		}
		return err
	}
	resp := raw.(*kmsg.StreamsGroupHeartbeatResponse)
	g.epoch, g.tellAll = resp.MemberEpoch, false
	g.interval = time.Duration(resp.HeartbeatIntervalMillis) * time.Millisecond
	if g.cfg.endpoint != nil && resp.EndpointInformationEpoch != g.endpointNo {
		g.endpointNo = resp.EndpointInformationEpoch
		g.cfg.app.heard(g.cfg, resp)
	}
	g.tellEvery = time.Duration(resp.TaskOffsetIntervalMillis) * time.Millisecond
	for _, x := range []struct {
		from []kmsg.TaskIDs
		to   *[]int32
	}{{resp.ActiveTasks, &g.target}, {resp.StandbyTasks, &g.copies}, {resp.WarmupTasks, &g.warmups}} {
		if x.from != nil { // nil means no change
			*x.to = nil
			for _, t := range x.from {
				*x.to = append(*x.to, t.Partitions...)
			}
			g.targetNo++
		}
	}
	return nil
}

func taskIDs(ps []int32) []kmsg.TaskIDs {
	if len(ps) == 0 {
		return []kmsg.TaskIDs{}
	}
	t := kmsg.NewTaskIDs()
	t.SubtopologyID, t.Partitions = subtopology, ps
	return []kmsg.TaskIDs{t}
}

func (g *group) loop(ctx context.Context) {
	for {
		if err := g.heartbeat(ctx); err != nil {
			g.mu.Lock()
			g.err = fmt.Errorf("heartbeat: %w", err)
			g.mu.Unlock()
			return
		}
		g.mu.Lock()
		d := g.interval
		if d <= 0 {
			d = time.Second
		}
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-g.wake:
		case <-time.After(d):
		}
	}
}

func (g *group) assignment() (target []int32, no int, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.target, g.targetNo, g.err
}

func (g *group) wanted() (copies, warmups []int32) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.copies), slices.Clone(g.warmups)
}

// reached notes how far the copy of a partition's state has got.
func (g *group) reached(partition int32, offsets int64) {
	g.mu.Lock()
	g.offsets[partition] = offsets
	g.mu.Unlock()
}

// holds tells the broker, at once, which partitions we now hold. A partition
// must be off this list only after its last transaction has ended.
func (g *group) holds(tasks map[int32]*task, copies, warmups []int32) {
	g.mu.Lock()
	g.owned = slices.Sorted(maps.Keys(tasks))
	g.ownCopies, g.ownWarmups = copies, warmups
	maps.DeleteFunc(g.offsets, func(p int32, _ int64) bool { return !slices.Contains(copies, p) && !slices.Contains(warmups, p) })
	g.tellAll = true
	g.mu.Unlock()
	select {
	case g.wake <- struct{}{}:
	default:
	}
}

func (g *group) leave(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	req := kmsg.NewPtrStreamsGroupHeartbeatRequest()
	req.Group, req.MemberID, req.MemberEpoch = g.cfg.App, g.id, -1
	g.toCoordinator(ctx, req)
}

// committed returns the saved input position per topic for one partition, or -1.
// RequireStable makes the broker hold back the answer while another member's
// transaction on this position is still undecided.
func (g *group) committed(ctx context.Context, partition int32) (map[string]int64, error) {
	for {
		req := kmsg.NewPtrOffsetFetchRequest()
		req.RequireStable = true
		rg := kmsg.NewOffsetFetchRequestGroup()
		rg.Group = g.cfg.App
		for _, t := range g.cfg.inputs {
			rt := kmsg.NewOffsetFetchRequestGroupTopic()
			rt.Topic, rt.Partitions = t, []int32{partition}
			rg.Topics = append(rg.Topics, rt)
		}
		req.Groups = append(req.Groups, rg)
		raw, err := g.coordinate(ctx, req, func(r kmsg.Response) int16 {
			if gs := r.(*kmsg.OffsetFetchResponse).Groups; len(gs) == 1 {
				return gs[0].ErrorCode
			}
			return kerr.UnknownServerError.Code
		})
		if err != nil {
			return nil, err
		}
		out := map[string]int64{}
		for _, t := range raw.(*kmsg.OffsetFetchResponse).Groups[0].Topics {
			for _, p := range t.Partitions {
				if perr := kerr.ErrorForCode(p.ErrorCode); perr != nil {
					err = perr
				} else {
					out[t.Topic] = p.Offset
				}
			}
		}
		if err == nil && len(out) == len(g.cfg.inputs) {
			return out, nil
		}
		if err == nil {
			return nil, errors.New("offset fetch: incomplete answer")
		}
		if !kerr.IsRetriable(err) {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("offset fetch: %w (last error: %v)", ctx.Err(), err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// commit saves the input positions. In a transaction they take effect only if
// the transaction commits. The broker refuses them if we are no longer a
// current member, which is what stops a member that was presumed dead. cl is the
// client whose transaction it is.
func (g *group) commit(ctx context.Context, cl *kgo.Client, next map[string]map[int32]int64, txnID string, inTxn bool) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if inTxn {
		pid, pepoch, err := cl.ProducerID(ctx)
		if err != nil {
			return err
		}
		req := kmsg.NewPtrTxnOffsetCommitRequest()
		req.TransactionalID, req.Group, req.ProducerID, req.ProducerEpoch = txnID, g.cfg.App, pid, pepoch
		req.Generation, req.MemberID = g.epoch, g.id
		for t, ps := range next {
			rt := kmsg.NewTxnOffsetCommitRequestTopic()
			rt.Topic = t
			for p, o := range ps {
				rp := kmsg.NewTxnOffsetCommitRequestTopicPartition()
				rp.Partition, rp.Offset = p, o
				rt.Partitions = append(rt.Partitions, rp)
			}
			req.Topics = append(req.Topics, rt)
		}
		_, err = g.coordinate(ctx, req, func(r kmsg.Response) int16 {
			for _, t := range r.(*kmsg.TxnOffsetCommitResponse).Topics {
				for _, p := range t.Partitions {
					if p.ErrorCode != 0 {
						return p.ErrorCode
					}
				}
			}
			return 0
		})
		return err
	}
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group, req.Generation, req.MemberID = g.cfg.App, g.epoch, g.id
	for t, ps := range next {
		rt := kmsg.NewOffsetCommitRequestTopic()
		rt.Topic = t
		for p, o := range ps {
			rp := kmsg.NewOffsetCommitRequestTopicPartition()
			rp.Partition, rp.Offset = p, o
			rt.Partitions = append(rt.Partitions, rp)
		}
		req.Topics = append(req.Topics, rt)
	}
	_, err := g.coordinate(ctx, req, func(r kmsg.Response) int16 {
		for _, t := range r.(*kmsg.OffsetCommitResponse).Topics {
			for _, p := range t.Partitions {
				if p.ErrorCode != 0 {
					return p.ErrorCode
				}
			}
		}
		return 0
	})
	return err
}
