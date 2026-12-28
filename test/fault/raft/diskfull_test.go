//go:build fault

package raft_test

// Disk full on a Raft node (task 09.04's degraded-matrix row "disk-full simulation on Raft node"):
// the follower's storage fails every write with ENOSPC, as a full (or read-only) disk does.

import (
	"errors"
	"fmt"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"github.com/daishakpatel/flowforge/internal/raftkv/kvtest"
	"github.com/daishakpatel/flowforge/internal/raftkv/storage"
)

// fullDisk fails every Save with ENOSPC while full holds its member's id.
type fullDisk struct {
	storage.Storage
	id   uint64
	full *atomic.Uint64
}

func (d fullDisk) Save(hs *pb.HardState, ents []*pb.Entry, snap *pb.Snapshot) error {
	if d.full.Load() == d.id {
		return fmt.Errorf("write raft log: %w", syscall.ENOSPC)
	}
	return d.Storage.Save(hs, ents, snap)
}

func TestFault_X6_DiskFullFollower(t *testing.T) {
	s := newScenario(t, "X6", "Disk full on a follower", inProcess,
		"one follower's storage fails every write with ENOSPC (a full disk); later the disk is freed and the node restarted",
		"the follower stops itself instead of acknowledging entries it could not persist; the leader is unchanged and writes keep succeeding; "+
			"linearizable; after the restart it catches up and converges")
	var full atomic.Uint64
	c := prodCluster(t, kvtest.Options{WrapStorage: func(id uint64, st storage.Storage) storage.Storage {
		return fullDisk{Storage: st, id: id, full: &full}
	}})
	l := s.startLoad(c.Endpoints(), clientsPer)
	probe := s.client(c.Endpoints(), 50)
	defer closeClient(probe)
	s.run(time.Second)
	lead := c.WaitLeader(10 * time.Second)
	f := c.Others(lead)[0]
	node := c.Member(f).Node
	s.inject(func() { full.Store(f) })
	select {
	case <-node.Done():
	case <-time.After(10 * time.Second):
		t.Fatalf("follower %d kept running with a full disk", f)
	}
	if err := node.Err(); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("follower %d stopped with %v, want ENOSPC", f, err)
	}
	ttr := s.recover(probe, 5*time.Second)
	s.run(2 * time.Second)
	if now := c.Leader(); now != lead {
		t.Fatalf("leader changed from %d to %d when follower %d's disk filled", lead, now, f)
	}
	s.observe("follower %d stopped on ENOSPC (%v); leader %d unchanged; writes continued (first after the fault in %.3f s)", f, node.Err(), lead, ttr.Seconds())
	full.Store(0)
	c.Kill(f)
	c.Start(f)
	if !caughtUp(c, f, lead, 15*time.Second) {
		t.Fatalf("follower %d did not catch up once its disk was freed", f)
	}
	l.stop()
	s.check()
	s.converged(c, c.IDs())
}
