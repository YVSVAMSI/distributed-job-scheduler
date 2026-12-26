package main

import (
	"database/sql"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCycleHTTP(t *testing.T) {
	s := setup(t)
	a, e := s.submit(Job{Tenant: "a"}, "")
	must(t, e)
	// Simulate a preexisting back-edge immediately after the new ID is allocated.
	_, e = s.Exec(fmt.Sprintf(`CREATE FUNCTION backedge() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO dependencies(child,parent) VALUES('%s',NEW.id);RETURN NEW;END $$;
CREATE TRIGGER backedge AFTER INSERT ON jobs FOR EACH ROW EXECUTE FUNCTION backedge()`, a))
	must(t, e)
	w := httptest.NewRecorder()
	s.api().ServeHTTP(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(fmt.Sprintf(`{"tenant":"a","depends_on":["%s"]}`, a))))
	if w.Code != 400 || !strings.Contains(w.Body.String(), "cycle") {
		t.Fatal(w.Code, w.Body.String())
	}
	var n int
	must(t, s.QueryRow("SELECT count(*) FROM jobs").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}
func TestDiamond(t *testing.T) {
	for _, dead := range []bool{false, true} {
		s := setup(t)
		job := Job{Tenant: "a", Max: 1}
		a, e := s.submit(job, "")
		must(t, e)
		b, e := s.submit(job, "")
		must(t, e)
		job.Parents = []string{a, b}
		child, e := s.submit(job, "")
		must(t, e)
		for _, id := range []string{a, b} {
			c, e := s.claim()
			must(t, e)
			must(t, s.renew(c, true))
			var got string
			must(t, s.QueryRow("SELECT job_id FROM runs WHERE id=$1", c.ID).Scan(&got))
			if got != id {
				t.Fatal(got)
			}
			if dead && id == b {
				must(t, s.fail(c))
			} else {
				must(t, s.finish(c))
			}
			must(t, s.unblock())
		}
		must(t, s.unblock())
		want := "cancelled"
		if !dead {
			want = "done"
			c, e := s.claim()
			must(t, e)
			must(t, s.renew(c, true))
			must(t, s.finish(c))
		}
		var n int
		must(t, s.QueryRow("SELECT count(*) FROM runs WHERE job_id=$1 AND state=$2 AND (started IS NULL)=$3 AND attempt=CASE WHEN $3 THEN 0 ELSE 1 END", child, want, dead).Scan(&n))
		if n != 1 {
			t.Fatal(n)
		}
		if _, e = s.claim(); e != sql.ErrNoRows {
			t.Fatal(e)
		}
	}
}
func TestChain50(t *testing.T) {
	s := setup(t)
	j := Job{Tenant: "a"}
	for range 50 {
		id, e := s.submit(j, "")
		must(t, e)
		j.Parents = []string{id}
	}
	for range 50 {
		must(t, s.unblock())
		c, e := s.claim()
		must(t, e)
		must(t, s.renew(c, true))
		if _, e = s.claim(); e != sql.ErrNoRows {
			t.Fatal(e)
		}
		must(t, s.finish(c))
	}
	var n int
	must(t, s.QueryRow(`SELECT count(*) FROM dependencies d JOIN runs c ON c.job_id=d.child JOIN runs p ON p.job_id=d.parent WHERE c.started>p.finished AND c.state='done'`).Scan(&n))
	if n != 49 {
		t.Fatal(n)
	}
}
