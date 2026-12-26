package main

import (
	"context"
	"database/sql"
	"fmt"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"net/http/httptest"
	"os"
	"os/exec"
	"scheduler/rpc"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

var sequence atomic.Int64

func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}
func setup(t *testing.T) Store {
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL (libpq keyword format)")
	}
	ns := fmt.Sprintf("test_%d_%d", os.Getpid(), sequence.Add(1))
	db, e := sql.Open("postgres", url+" search_path="+ns)
	must(t, e)
	t.Cleanup(func() { db.Exec("DROP SCHEMA " + ns + " CASCADE"); db.Close() })
	_, e = db.Exec("CREATE SCHEMA " + ns + ";" + schema)
	must(t, e)
	return Store{db, 10 * time.Second}
}
func seed(t *testing.T, s Store, n int) {
	_, e := s.Exec(`WITH j AS (INSERT INTO jobs(tenant) SELECT 'a' FROM generate_series(1,$1) RETURNING *) INSERT INTO runs(job_id,tenant,scheduled_for,available) SELECT id,tenant,now(),now() FROM j`, n)
	must(t, e)
}
func TestSingle(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.finish(c))
	var st string
	must(t, s.QueryRow("select state from runs").Scan(&st))
	if st != "done" {
		t.Fatal(st)
	}
	if _, e = s.claim(); e != sql.ErrNoRows {
		t.Fatal(e)
	}
}
func TestConcurrent(t *testing.T) {
	s := setup(t)
	seed(t, s, 100)
	out := make(chan int64, 120)
	for range 12 {
		go func() {
			defer func() { out <- 0 }()
			for {
				c, e := s.claim()
				if e == sql.ErrNoRows {
					return
				}
				if e != nil {
					t.Error(e)
					return
				}
				out <- c.ID
			}
		}()
	}
	seen := map[int64]bool{}
	for n := 0; n < 12; {
		id := <-out
		if id == 0 {
			n++
			continue
		}
		if seen[id] {
			t.Fatal("duplicate", id)
		}
		seen[id] = true
	}
	if len(seen) != 100 {
		t.Fatal(len(seen))
	}
}
func TestLease(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.renew(c, false))
	must(t, s.reap())
	time.Sleep(170 * time.Millisecond)
	if _, e = s.claim(); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	_, e = s.Exec("update runs set lease_expiry=now()")
	must(t, e)
	if s.renew(c, false) == nil {
		t.Fatal("revived")
	}
	must(t, s.reap())
	time.Sleep(170 * time.Millisecond)
	next, e := s.claim()
	must(t, e)
	if c.ID != next.ID {
		t.Fatal(next)
	}
}
func TestZombie(t *testing.T) {
	if url := os.Getenv("ZOMBIE_DB"); url != "" {
		db, e := sql.Open("postgres", url)
		must(t, e)
		s := Store{db, time.Second}
		must(t, syscall.Kill(os.Getpid(), syscall.SIGSTOP))
		if e = s.complete(Claim{1, 1}, "late"); e != sql.ErrNoRows {
			t.Fatal(e)
		}
		return
	}
	s := setup(t)
	seed(t, s, 1)
	s.lease = 250 * time.Millisecond
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	var ns string
	must(t, s.QueryRow("select current_schema()").Scan(&ns))
	cmd := exec.Command(os.Args[0], "-test.run=^TestZombie$")
	cmd.Env = append(os.Environ(), "ZOMBIE_DB="+os.Getenv("TEST_DATABASE_URL")+" search_path="+ns)
	cmd.Stderr = os.Stderr
	cmd.Stdout = os.Stdout
	must(t, cmd.Start())
	defer cmd.Process.Kill()
	var status syscall.WaitStatus
	_, e = syscall.Wait4(cmd.Process.Pid, &status, syscall.WUNTRACED, nil)
	must(t, e)
	if status&0xff != 0x7f || syscall.Signal(status>>8) != syscall.SIGSTOP {
		t.Fatal(status)
	}
	time.Sleep(300 * time.Millisecond)
	must(t, s.reap())
	time.Sleep(170 * time.Millisecond)
	s.lease = time.Second
	d, e := s.claim()
	must(t, e)
	must(t, s.renew(d, true))
	must(t, s.finish(d))
	must(t, cmd.Process.Signal(syscall.SIGCONT))
	must(t, cmd.Wait())
	var n int
	must(t, s.QueryRow("select count(*) from events where kind='rejected' and token<current_token").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}
func TestBudget(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	_, e := s.Exec("update jobs set max_attempts=2")
	must(t, e)
	for range 2 {
		c, e := s.claim()
		must(t, e)
		must(t, s.renew(c, true))
		must(t, s.fail(c))
		var delay float64
		must(t, s.QueryRow("select extract(epoch from available-now()) from runs").Scan(&delay))
		if delay <= 0 || delay > .31 {
			t.Fatal(delay)
		}
		_, e = s.Exec("update runs set available=now()")
		must(t, e)
	}
	var state string
	must(t, s.QueryRow("select state from runs").Scan(&state))
	if state != "dead" {
		t.Fatal(state)
	}
}
func TestRebalance(t *testing.T) {
	a := assign([]string{"a", "b", "c"})
	b := assign([]string{"b", "a"})
	moved := 0
	for i, v := range a {
		if v == "c" {
			moved++
		} else if b[i] != v {
			t.Fatal(i)
		}
	}
	if moved == 0 || moved == 64 {
		t.Fatal(moved)
	}
}
func TestDST(t *testing.T) {
	cal, e := parse("30 2 * * *", "Europe/Berlin")
	must(t, e)
	if cal.Next(time.Date(2025, 3, 30, 0, 0, 0, 0, time.UTC)).Day() != 31 {
		t.Fatal("spring gap")
	}
	a := cal.Next(time.Date(2025, 10, 26, 0, 0, 0, 0, time.UTC))
	b := cal.Next(a)
	if b.Sub(a) != time.Hour {
		t.Fatal(a, b)
	}
	for p, n := range map[string]int{"once": 1, "skip": 0, "catchup": 2} {
		due, next := plan(cal, a, b, p)
		if len(due) != n || !next.After(b) {
			t.Fatal(p, due, next)
		}
	}
}
func TestCron(t *testing.T) {
	s := setup(t)
	_, e := s.Exec("insert into jobs(tenant,schedule,policy,next_at) values('a','* * * * *','catchup',date_trunc('minute',now())-interval '3 minutes')")
	must(t, e)
	must(t, s.tick())
	must(t, s.tick())
	var n int
	must(t, s.QueryRow("select count(*) from runs").Scan(&n))
	if n != 4 {
		t.Fatal(n)
	}
}
func TestFair(t *testing.T) {
	s := setup(t)
	seed(t, s, 50)
	_, e := s.Exec("update runs set priority=9 where id=4;insert into tenants(name) values('z');update runs set tenant='z' where id=50;update tenants set rate=1")
	must(t, e)
	if _, e = s.take([]int{1}); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	for _, id := range []int64{4, 50} {
		c, e := s.claim()
		must(t, e)
		if c.ID != id {
			t.Fatal(c)
		}
	}
	if _, e = s.claim(); e != sql.ErrNoRows {
		t.Fatal(e)
	}
}
func TestAdmission(t *testing.T) {
	w := worker{slots: make(chan struct{}, 1)}
	w.slots <- struct{}{}
	_, e := w.Execute(context.Background(), &rpc.Ticket{})
	if status.Code(e) != codes.ResourceExhausted {
		t.Fatal(e)
	}
	for range 100 {
		if j := jitter(); j < time.Millisecond || j > 20*time.Millisecond {
			t.Fatal(j)
		}
	}
}
func TestDAG(t *testing.T) {
	s := setup(t)
	a, e := s.submit(Job{Tenant: "a"}, "")
	must(t, e)
	b, e := s.submit(Job{Tenant: "a", Parents: []string{a}}, "")
	must(t, e)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.unblock())
	if _, e = s.claim(); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	must(t, s.finish(c))
	must(t, s.unblock())
	d, e := s.claim()
	must(t, e)
	must(t, s.renew(d, true))
	must(t, s.cancel(b))
	if s.finish(d) != sql.ErrNoRows {
		t.Fatal("cancel ignored")
	}
}
func TestAPI(t *testing.T) {
	s := setup(t)
	m := s.api()
	w := httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(`{"tenant":"test"}`)))
	if w.Code != 201 {
		t.Fatal(w.Body)
	}
	w = httptest.NewRecorder()
	m.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "scheduler_queue_depth 1") {
		t.Fatal(w.Body)
	}
}
func TestChecker(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.finish(c))
	must(t, s.check(1, "infinity"))
	for _, q := range []string{"insert into events(run_id,kind,token,current_token) values(1,'done',0,1)", "delete from events where token=0;delete from effects", "delete from runs"} {
		_, e = s.Exec(q)
		must(t, e)
		if s.check(1, "infinity") != errInvariant {
			t.Fatal(q)
		}
	}
}

func (s Store) finish(c Claim) error  { return s.complete(c, "") }
func (s Store) claim() (Claim, error) { return s.take(nil) }

func TestWrongResult(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.complete(c, "wrong"))
	if s.check(1, "infinity") != errInvariant {
		t.Fatal("undetected result corruption")
	}
}
func TestLateCompletion(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	_, e = s.Exec("UPDATE runs SET lease_expiry=now()")
	must(t, e)
	if s.finish(c) != sql.ErrNoRows {
		t.Fatal("accepted expired result before reclaim")
	}
}
