package main

import (
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestIdempotencyKey(t *testing.T) {
	s := setup(t)
	m := s.api()
	type reply struct {
		code int
		id   string
	}
	post := func(body string) reply {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", "/jobs", strings.NewReader(body))
		r.Header.Set("Idempotency-Key", "key")
		m.ServeHTTP(w, r)
		var j struct{ ID string }
		json.Unmarshal(w.Body.Bytes(), &j)
		return reply{w.Code, j.ID}
	}
	const body = `{"tenant":"a"}`
	ch := make(chan reply, 8)
	for range 8 {
		go func() { ch <- post(body) }()
	}
	ids := map[string]bool{}
	codes := map[int]int{}
	for range 8 {
		v := <-ch
		ids[v.id] = true
		codes[v.code]++
	}
	if codes[201] != 1 || codes[200] != 7 || len(ids) != 1 || ids[""] {
		t.Fatal(ids, codes)
	}
	if v := post(body); v.code != 200 || !ids[v.id] {
		t.Fatal(v)
	}
	if v := post(`{"tenant":"a","priority":2}`); v.code != 409 {
		t.Fatal(v)
	}
	var n int
	must(t, s.QueryRow("SELECT count(*) FROM jobs").Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
	if v := post(`{"tenant":"b"}`); v.code != 201 || ids[v.id] {
		t.Fatal(v)
	}
}
func TestDuplicateCompletion(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	must(t, s.finish(c))
	if e = s.finish(c); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	var n int
	must(t, s.QueryRow("SELECT count(*) FROM effects WHERE run_id=$1", c.ID).Scan(&n))
	if n != 1 {
		t.Fatal(n)
	}
}
