package main

import (
	"database/sql"
	"testing"
)

func moveFixture(t *testing.T) (Store, owners, assignment) {
	s := setup(t)
	seed(t, s, 1)
	_, e := s.Exec("UPDATE runs SET shard=5")
	must(t, e)
	m := assign([]string{"A"})
	a, e := s.rebalance(m, nil)
	must(t, e)
	return s, m, a
}

// Drive two scheduler claim loops independently. Freeze A's view during transfer.
func TestSchedulerEpochTransfer(t *testing.T) {
	s, m, a := moveFixture(t)
	results := make(chan error, 2)
	node := func(id string) chan assignment {
		in := make(chan assignment)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for view := range in {
				_, e := s.claimOwned(view.forNode(id))
				results <- e
			}
		}()
		t.Cleanup(func() { close(in); <-done })
		return in
	}
	A, B := node("A"), node("B")
	m[5] = "B"
	b, e := s.rebalance(m, nil)
	must(t, e)
	if b[5].Epoch != a[5].Epoch+1 || b[4] != a[4] {
		t.Fatal("incorrect epoch change")
	}
	A <- a
	if e := <-results; e != sql.ErrNoRows {
		t.Fatal(e)
	}
	B <- b
	must(t, <-results)
	var epoch int64
	must(t, s.QueryRow("SELECT shard_epoch FROM runs").Scan(&epoch))
	if epoch != b[5].Epoch {
		t.Fatal(epoch)
	}
}
func TestMovedShardCompletion(t *testing.T) {
	s, m, a := moveFixture(t)
	c, e := s.claimOwned(a.forNode("A"))
	must(t, e)
	must(t, s.renew(c, true))
	m[5] = "B"
	_, e = s.rebalance(m, nil)
	must(t, e)
	if s.finish(c) != sql.ErrNoRows {
		t.Fatal("stale completion")
	}
	if s.renew(c, false) != sql.ErrNoRows {
		t.Fatal("stale heartbeat")
	}
	var n int
	must(t, s.QueryRow("SELECT count(*) FROM events WHERE kind='rejected' AND reason='stale_shard_epoch' AND NOT EXISTS(SELECT 1 FROM effects)").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}

// Existing isolated store fixtures start at epoch zero.
func (s Store) take(shards []int) (Claim, error) {
	if shards == nil {
		for i := range 64 {
			shards = append(shards, i)
		}
	}
	return s.claimOwned(grants{shards, make([]int64, len(shards))})
}
