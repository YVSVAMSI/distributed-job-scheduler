package main

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPreparedClaimEpoch(t *testing.T) {
	s := setup(t)
	seed(t, s, 20)
	stmt, e := s.Prepare(claimSQL)
	must(t, e)
	defer stmt.Close()
	g := grants{[]int{0}, []int64{0}}
	// Wait out the independent rate limiter, including before the negative assertion.
	waitForSlot := func() {
		_, err := s.Exec("select pg_sleep(greatest(0,extract(epoch from next_slot-clock_timestamp()))) from tenants where isfinite(next_slot)")
		must(t, err)
	}
	for range 10 {
		waitForSlot()
		c, e := s.claimPrepared(g, stmt)
		must(t, e)
		if c.Token != 1 {
			t.Fatal(c)
		}
	}
	_, e = s.Exec("update shard_epochs set epoch=1 where shard=0")
	must(t, e)
	waitForSlot()
	if _, e = s.claimPrepared(g, stmt); e != sql.ErrNoRows {
		t.Fatal("stale prepared claim", e)
	}
	g.epochs[0] = 1
	_, e = s.claimPrepared(g, stmt)
	must(t, e)
}

func TestTenantCertificates(t *testing.T) {
	s := setup(t)
	api := s.protectedAPI()
	call := func(cn, method, path, body string, status int) string {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if cn != "" {
			r.TLS = &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{Subject: pkix.Name{CommonName: cn}}}}}
		}
		w := httptest.NewRecorder()
		api.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s %d %s", cn, path, w.Code, w.Body)
		}
		return w.Body.String()
	}
	body := "{\"tenant\":\"red\"}"
	call("", "POST", "/jobs", body, 403)
	call("tenant:blue", "POST", "/jobs", body, 403)
	call("tenant:red", "POST", "/jobs", "{\"tenant\":\"red\",\"Tenant\":\"blue\"}", 403)
	var j struct{ ID string }
	must(t, json.Unmarshal([]byte(call("tenant:red", "POST", "/jobs", body, 201)), &j))
	for _, method := range []string{"GET", "DELETE"} {
		call("tenant:blue", method, "/jobs/"+j.ID, "", 404)
		call("tenant:red", method, "/jobs/"+j.ID, "", map[string]int{"GET": 200, "DELETE": 204}[method])
	}
	call("tenant:red", "GET", "/metrics", "", 403)
	call("monitor", "GET", "/metrics", "", 200)
}

func TestTLSFailsClosed(t *testing.T) {
	t.Setenv("SCHEDULER_TLS_DIR", t.TempDir())
	if _, err := transportTLS(); err == nil {
		t.Fatal("missing credentials")
	}
}

func TestLowerTokenMetric(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	if s.complete(Claim{c.ID, 0}, "") != sql.ErrNoRows {
		t.Fatal("accepted stale token")
	}
	must(t, s.complete(c, ""))
	if s.complete(c, "") != sql.ErrNoRows {
		t.Fatal("accepted duplicate")
	}
	w := httptest.NewRecorder()
	s.api().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, line := range []string{"stale_fence_rejections_total 2\n", "scheduler_lower_token_rejections_total 1\n"} {
		if !strings.Contains(w.Body.String(), line) {
			t.Fatalf("missing %s", line)
		}
	}
}

func TestClaimPlanSelection(t *testing.T) {
	s := setup(t)
	for _, v := range []string{"", "off", "on", "mistyped"} {
		t.Setenv("PREPARE_CLAIMS", v)
		stmt, e := s.schedulerPlan()
		if v == "mistyped" {
			if e == nil {
				t.Fatal("invalid setting accepted")
			}
			continue
		}
		must(t, e)
		if (stmt != nil) != (v == "on") {
			t.Fatal("unexpected plan", v)
		}
		if stmt != nil {
			must(t, stmt.Close())
		}
	}
}
