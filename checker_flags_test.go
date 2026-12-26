package main

import (
	"database/sql"
	"os"
	"testing"
)

func TestCheckerManifest(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.finish(c))
	var id string
	must(t, s.QueryRow("SELECT job_id FROM runs").Scan(&id))
	path := t.TempDir() + "/submitted.txt"
	args := []string{"--manifest", path}
	must(t, os.WriteFile(path, []byte(id+"\n"), 0600))
	must(t, s.checkArgs(args))
	must(t, os.WriteFile(path, []byte("00000000-0000-0000-0000-000000000000"), 0600))
	if e = s.checkArgs(args); e != errInvariant {
		t.Fatal(e)
	}
}
func TestCheckerExpectRejections(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.finish(c))
	args := []string{"--expect-rejections", "1"}
	if e = s.checkArgs(args); e != errInvariant {
		t.Fatal(e)
	}
	if e = s.finish(Claim{c.ID, 0}); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	must(t, s.checkArgs(args))
	if e = s.checkArgs([]string{"--expect-rejections", "2"}); e != errInvariant {
		t.Fatal(e)
	}
}
