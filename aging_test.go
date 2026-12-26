package main

import (
	"testing"
	"time"
)

func TestTenantBacklog(t *testing.T) {
	s := setup(t)
	seed(t, s, 5000)
	_, e := s.Exec("UPDATE runs SET priority=9")
	must(t, e)
	id, e := s.submit(Job{Tenant: "b"}, "")
	must(t, e)
	start := time.Now()
	for range 2 {
		cycle := time.Now()
		c, e := s.claim()
		must(t, e)
		must(t, s.renew(c, true))
		var job string
		var lag float64
		must(t, s.QueryRow("SELECT job_id,extract(epoch FROM started-scheduled_for) FROM runs WHERE id=$1", c.ID).Scan(&job, &lag))
		if job == id {
			if lag > 30+time.Since(cycle).Seconds() {
				t.Fatal(lag)
			}
			t.Log("B started after", time.Since(start))
			return
		}
	}
	t.Fatal("B starved")
}
func TestAging(t *testing.T) {
	s := setup(t)
	seed(t, s, 2)
	_, e := s.Exec("UPDATE runs SET available=now()-interval '31 seconds' WHERE id=1; UPDATE runs SET priority=5 WHERE id=2")
	must(t, e)
	c, e := s.claim()
	must(t, e)
	if c.ID != 1 {
		t.Fatalf("newer job %d won", c.ID)
	}
}
func TestConfiguredAging(t *testing.T) {
	t.Setenv("AGING_WINDOW", "1s")
	s := setup(t)
	seed(t, s, 2)
	_, e := s.Exec("UPDATE runs SET available=now()-interval '2 seconds' WHERE id=1; UPDATE runs SET priority=9 WHERE id=2")
	must(t, e)
	c, e := s.claim()
	must(t, e)
	if c.ID != 1 {
		t.Fatal(c)
	}
}

func TestClaimPlan(t *testing.T) {
	s := setup(t)
	seed(t, s, 5000)
	_, e := s.Exec("ANALYZE runs; ANALYZE tenants; ANALYZE shard_epochs")
	must(t, e)
	rows, e := s.Query("EXPLAIN (ANALYZE, BUFFERS) "+claimSQL, "{0}", s.lease.Milliseconds(), "{0}", (30 * time.Second).Microseconds())
	must(t, e)
	defer rows.Close()
	for rows.Next() {
		var line string
		must(t, rows.Scan(&line))
		t.Log(line)
	}
	must(t, rows.Err())
}
