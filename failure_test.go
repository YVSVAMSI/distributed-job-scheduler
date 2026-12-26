package main

import (
	"database/sql"
	"testing"
)

func TestStaleFailure(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	old, e := s.claim()
	must(t, e)
	must(t, s.renew(old, true))
	_, e = s.Exec("UPDATE runs SET lease_expiry=now()")
	must(t, e)
	must(t, s.reap())
	_, e = s.Exec("UPDATE runs SET available=now()")
	must(t, e)
	next, e := s.claim()
	must(t, e)
	must(t, s.renew(next, true))
	if e = s.fail(old); e != sql.ErrNoRows {
		t.Fatalf("stale failure returned %v", e)
	}
	var n int
	must(t, s.QueryRow(`SELECT count(*) FROM runs r JOIN events e ON e.run_id=r.id WHERE r.state='running' AND r.fencing_token=$1 AND e.kind='rejected' AND e.token=$2 AND e.current_token=$1`, next.Token, old.Token).Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}
