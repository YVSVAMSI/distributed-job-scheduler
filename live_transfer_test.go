package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	kv "go.etcd.io/etcd/client/v3"
)

// Use the real scheduler loop and election in a separate process. With no
// registered workers the test controls claim timing via the stdin barrier.
func liveScheduler(t *testing.T, id string) {
	db, e := sql.Open("postgres", os.Getenv("LIVE_DSN"))
	must(t, e)
	s := Store{db, 3 * time.Second}
	go s.schedule(id, 2)
	c, e := kv.New(kv.Config{Endpoints: []string{os.Getenv("ETCD_ENDPOINTS")}, DialTimeout: time.Second})
	must(t, e)
	defer c.Close()
	var held grants
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		if in.Text() == "fresh" {
			held = discover(c, id).grants
		}
		claim, e := s.claimOwned(held)
		if e != nil && e != sql.ErrNoRows {
			t.Fatal(e)
		}
		must(t, json.NewEncoder(os.Stdout).Encode(claim))
	}
}

func TestLiveShardTransfer(t *testing.T) {
	if id := os.Getenv("LIVE_TEST_NODE"); id != "" {
		liveScheduler(t, id)
		return
	}
	if _, e := exec.LookPath("etcd"); e != nil {
		t.Skip("etcd is not installed on PATH; live ownership transfer unavailable")
	}
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Fatal("set TEST_DATABASE_URL for live scheduler integration")
	}
	s := setup(t)
	var ns string
	must(t, s.QueryRow("SELECT current_schema()").Scan(&ns))
	dir := t.TempDir()
	endpoint := func() string {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		must(t, e)
		defer l.Close()
		return "http://" + l.Addr().String()
	}
	client, peer := endpoint(), endpoint()
	member := exec.Command("python3", "scripts/etcd-member.py", filepath.Join(dir, "data"), client, peer)
	log, e := os.Create(filepath.Join(dir, "member.log"))
	must(t, e)
	defer log.Close()
	member.Stdout = log
	member.Stderr = log
	must(t, member.Start())
	defer func() { member.Process.Signal(os.Interrupt); member.Wait() }()
	wait := func(label string, timeout time.Duration, ok func() bool) {
		end := time.Now().Add(timeout)
		for time.Now().Before(end) {
			if ok() {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("timeout waiting for %s", label)
	}
	wait("isolated etcd health", 12*time.Second, func() bool {
		r, e := (&http.Client{Timeout: 250 * time.Millisecond}).Get(client + "/health")
		if e != nil {
			return false
		}
		defer r.Body.Close()
		return r.StatusCode == 200
	})
	c, e := kv.New(kv.Config{Endpoints: []string{client}, DialTimeout: time.Second})
	must(t, e)
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Second)
	defer cancel()
	start := func(id string) (func(string) Claim, func()) {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLiveShardTransfer$", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), "ETCD_ENDPOINTS="+client, "LIVE_TEST_NODE="+id, "LIVE_DSN="+os.Getenv("TEST_DATABASE_URL")+" search_path="+ns)
		cmd.Stderr = os.Stderr
		in, e := cmd.StdinPipe()
		must(t, e)
		out, e := cmd.StdoutPipe()
		must(t, e)
		must(t, cmd.Start())
		decoder := json.NewDecoder(out)
		return func(mode string) Claim {
			_, e := fmt.Fprintln(in, mode)
			must(t, e)
			var v Claim
			must(t, decoder.Decode(&v))
			return v
		}, func() { in.Close(); cmd.Wait() }
	}
	// Compare the complete published map against durable generations.
	matches := func(want owners) bool {
		r, e := c.Get(ctx, prefix+"owners")
		must(t, e)
		if len(r.Kvs) != 1 {
			return false
		}
		var view assignment
		must(t, json.Unmarshal(r.Kvs[0].Value, &view))
		rows, e := s.Query("SELECT shard,owner,epoch FROM shard_epochs")
		must(t, e)
		defer rows.Close()
		count := 0
		for rows.Next() {
			var i int
			var v ownership
			must(t, rows.Scan(&i, &v.Owner, &v.Epoch))
			if want[i] == "" || want[i] != v.Owner || v != view[i] {
				return false
			}
			count++
		}
		must(t, rows.Err())
		return count == len(want)
	}
	both := assign([]string{"A", "B"})
	shard := -1
	for i, id := range both {
		if id == "B" {
			shard = i
			break
		}
	}
	if shard < 0 {
		t.Fatal("no B shard")
	}
	a, stopA := start("A")
	defer stopA()
	wait("A onboarding", 6*time.Second, func() bool { return matches(assign([]string{"A"})) })
	members, e := c.Get(ctx, prefix+"scheduler/", kv.WithPrefix())
	must(t, e)
	if len(members.Kvs) != 1 || string(members.Kvs[0].Value) != "A" {
		t.Fatal("expected A alone")
	}
	lease := kv.LeaseID(members.Kvs[0].Lease)
	ttl, e := c.TimeToLive(ctx, lease)
	must(t, e)
	limit := time.Duration(ttl.GrantedTTL) * time.Second
	epoch := func() int64 {
		var v int64
		must(t, s.QueryRow("SELECT epoch FROM shard_epochs WHERE shard=$1", shard).Scan(&v))
		return v
	}
	old := epoch()
	seed(t, s, 1)
	_, e = s.Exec("UPDATE runs SET shard=$1", shard)
	must(t, e)
	held := a("fresh")
	s.lease = 3 * time.Second
	must(t, s.renew(held, true))
	joined := time.Now()
	b, stopB := start("B")
	defer stopB()
	// Bound the gap using the start of the last confirmed all-A sample.
	// The observation includes time spent polling both stores.
	lastOwned := joined
	onlyA := assign([]string{"A"})
	wait("A to B map", limit, func() bool {
		sample := time.Now()
		if matches(onlyA) {
			lastOwned = sample
			return false
		}
		return matches(both)
	})
	joinGap := time.Since(lastOwned)
	joinBound := time.Since(joined)
	if epoch() != old+1 {
		t.Fatal("epoch did not advance exactly once")
	}
	t.Logf("shard=%d owner=A->B epoch=%d->%d B_start_to_map=%s join_gap_upper_bound=%s", shard, old, epoch(), joinBound, joinGap)
	if e = s.finish(held); e != sql.ErrNoRows {
		t.Fatalf("A completion: %v", e)
	}
	var rejected, effects int
	must(t, s.QueryRow(`SELECT count(*),(SELECT count(*) FROM effects) FROM events e JOIN runs r ON r.id=e.run_id WHERE e.reason='stale_shard_epoch' AND e.kind='rejected' AND e.token=$1 AND r.lease_expiry>clock_timestamp()`, held.Token).Scan(&rejected, &effects))
	if rejected != 1 || effects != 0 {
		t.Fatal(rejected, effects)
	}
	t.Log("A completion rejected while lease live: stale_shard_epoch; effects=0")
	wait("real reaper and retry delay", 6*time.Second, func() bool {
		var ok bool
		must(t, s.QueryRow("SELECT state='pending' AND available<=now() FROM runs").Scan(&ok))
		return ok
	})
	if v := a("cached"); v != (Claim{}) {
		t.Fatal("stale claim accepted", v)
	}
	next := b("fresh")
	if next.ID != held.ID || next.Token != held.Token+1 {
		t.Fatal(held, next)
	}
	must(t, s.renew(next, true))
	must(t, s.finish(next))
	if s.finish(next) != sql.ErrNoRows {
		t.Fatal("duplicate accepted")
	}
	must(t, s.QueryRow("SELECT count(*) FROM effects WHERE run_id=$1 AND token=$2", held.ID, next.Token).Scan(&effects))
	if effects != 1 {
		t.Fatal(effects)
	}
	must(t, s.check(1, "infinity"))
	t.Logf("A cached claim returned no rows; B reclaimed run=%d token=%d effects=%d", next.ID, next.Token, effects)
	if !matches(both) {
		t.Fatal("split ownership lost before revoke")
	}
	started := time.Now()
	_, e = c.Revoke(ctx, lease)
	must(t, e)
	wait("all B after revocation", limit, func() bool { return matches(assign([]string{"B"})) })
	bound := time.Since(started)
	t.Logf("all %d shards matched B in etcd and PostgreSQL; revoke_to_map=%s maximum_unowned_upper_bound=%s membership_TTL=%s", len(both), bound, max(joinGap, bound), limit)
	if max(joinGap, bound) > limit {
		t.Fatal("lease interval exceeded")
	}
}
