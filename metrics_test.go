package main

import (
	"database/sql"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRejectionAndLagMetrics(t *testing.T) {
	s := setup(t)
	seed(t, s, 1)
	c, e := s.claim()
	must(t, e)
	must(t, s.renew(c, true))
	if s.finish(Claim{c.ID, 0}) != sql.ErrNoRows {
		t.Fatal("accepted stale token")
	}
	w := httptest.NewRecorder()
	s.api().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	body := w.Body.String()
	for _, line := range []string{"# TYPE stale_fence_rejections_total counter", "stale_fence_rejections_total 1", "# TYPE scheduling_lag_seconds histogram", "scheduling_lag_seconds_count 1", `scheduling_lag_seconds_bucket{le="+Inf"} 1`, "scheduler_queue_depth 0"} {
		if !strings.Contains(body, line+"\n") {
			t.Fatalf("missing %s in %s", line, body)
		}
	}
	if strings.Count(body, "scheduling_lag_seconds_bucket{") != 13 {
		t.Fatal(body)
	}
}
