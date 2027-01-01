package gokstreams

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// copyOf is the state of a partition that another process works on, kept up to
// date here on disk.
type copyOf struct {
	cancel context.CancelFunc
	disk   chan *disk // gets the disk, or nil, once following has stopped
}

func (m *member) askForStandbys(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req := kmsg.NewPtrIncrementalAlterConfigsRequest()
	r := kmsg.NewIncrementalAlterConfigsRequestResource()
	r.ResourceType, r.ResourceName = kmsg.ConfigResourceTypeGroupConfig, m.cfg.App
	c := kmsg.NewIncrementalAlterConfigsRequestResourceConfig()
	n := strconv.Itoa(m.cfg.Standbys)
	c.Name, c.Value = "streams.num.standby.replicas", &n
	r.Configs = append(r.Configs, c)
	req.Resources = append(req.Resources, r)
	resp, err := req.RequestWith(ctx, m.cl)
	if err != nil {
		return err
	}
	for _, r := range resp.Resources {
		if err := kerr.ErrorForCode(r.ErrorCode); err != nil {
			if r.ErrorMessage != nil {
				return fmt.Errorf("%w: %s", err, *r.ErrorMessage)
			}
			return err
		}
	}
	return nil
}

// follow copies a partition's changelogs to disk until it is cancelled.
func (m *member) follow(ctx context.Context, partition int32, of int) *copyOf {
	ctx, cancel := context.WithCancel(ctx)
	c := &copyOf{cancel: cancel, disk: make(chan *disk, 1)}
	go func() {
		var d *disk
		for ctx.Err() == nil {
			err := error(nil)
			if d == nil {
				d, err = openDisk(m.cfg, partition, of)
			}
			if err == nil {
				err = m.copyChangelogs(ctx, d, partition)
			}
			if ctx.Err() != nil {
				break
			}
			m.cfg.Logf("partition %d: its standby copy stopped, trying again: %v", partition, err)
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
		c.disk <- d
	}()
	return c
}

func (m *member) copyChangelogs(ctx context.Context, d *disk, partition int32) error {
	type source struct {
		s    *store
		id   topicID
		next int64
	}
	from, sources := map[string]map[int32]kgo.Offset{}, map[string]*source{}
	adm := kadm.NewClient(m.cl)
	for _, name := range m.cfg.Stores {
		topic := m.cfg.changelog(name)
		topics, err := adm.ListTopics(ctx, topic)
		if err != nil {
			return err
		}
		if err := topics.Error(); err != nil {
			return err
		}
		ends, err := adm.ListEndOffsets(ctx, topic)
		if err != nil {
			return err
		}
		end, ok := ends.Lookup(topic, partition)
		if !ok || end.Err != nil {
			return fmt.Errorf("%s has no partition %d: %w", topic, partition, end.Err)
		}
		src := &source{s: newStore(d, name), id: topicID(topics[topic].ID)}
		if src.next, err = d.upTo(src.s, src.id, end.Offset); err != nil {
			return err
		}
		sources[topic] = src
		from[topic] = map[int32]kgo.Offset{partition: kgo.NewOffset().At(src.next)}
		if src.next == 0 {
			from[topic][partition] = kgo.NewOffset().AtStart()
		}
	}
	if len(sources) == 0 {
		<-ctx.Done()
		return nil
	}
	cl, err := kgo.NewClient(append(m.cfg.connect(),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.KeepControlRecords(), // transaction markers show how far we have read
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.ConsumePartitions(from),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()
	for {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		for _, fe := range fs.Errors() {
			return fmt.Errorf("fetch %s/%d: %w", fe.Topic, fe.Partition, fe.Err)
		}
		var failed error
		fs.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 || failed != nil {
				return
			}
			src := sources[p.Topic]
			var rs []*kgo.Record
			for _, r := range p.Records {
				if !r.Attrs.IsControl() {
					rs = append(rs, r)
				}
			}
			src.next = p.Records[len(p.Records)-1].Offset + 1
			failed = d.apply(src.s, src.id, rs, src.next)
		})
		if failed != nil {
			return failed
		}
		sum := int64(0)
		for _, src := range sources {
			sum += src.next
		}
		m.g.reached(partition, sum)
	}
}
