package main

import (
	"errors"
	"fmt"
)

var errInvariant = errors.New("invariant violation")

// Audit a quiescent success-only cohort in one MVCC snapshot.
func (s Store) check(expected int, deadline string) error {
	var total, bad, missing, expired, rejected int
	var lag float64
	e := s.QueryRow(`
WITH log AS (
 SELECT *,count(*) FILTER(WHERE kind='leased') OVER(PARTITION BY run_id ORDER BY seq) AS ordinal,
 max(token) FILTER(WHERE kind='leased') OVER(PARTITION BY run_id ORDER BY seq) AS high FROM events
), audit AS (
 SELECT run_id,count(*) FILTER(WHERE kind='created') created,
 count(*) FILTER(WHERE kind='done') commits,
 count(*) FILTER(WHERE kind='leased') claims,
 max(high) highest,
 bool_or((kind='leased' AND token<>ordinal)
 OR (kind IN ('done','running') AND (token IS DISTINCT FROM high OR token<>current_token))
 OR (kind='rejected' AND current_token IS DISTINCT FROM high)) invalid,
 count(*) FILTER(WHERE kind='expired') expired,
 count(*) FILTER(WHERE kind='rejected' AND token<current_token) rejected
 FROM log GROUP BY run_id
)
SELECT count(r.id),count(*) FILTER(WHERE r.id IS NULL OR a.run_id IS NULL OR
 a.created<>1 OR commits<>1 OR highest IS DISTINCT FROM r.fencing_token OR claims<>highest OR invalid
 OR finished<started OR state<>'done' OR f.result IS DISTINCT FROM coalesce(j.payload->>'text','') OR f.token IS DISTINCT FROM r.fencing_token OR finished IS NULL OR finished>$1::timestamptz OR started IS NULL OR started<scheduled_for),
 (SELECT count(*) FROM jobs j WHERE schedule='' AND NOT EXISTS(SELECT 1 FROM runs WHERE job_id=j.id)),
 coalesce(sum(expired),0),coalesce(sum(rejected),0),
 coalesce(percentile_cont(.99) WITHIN GROUP(ORDER BY extract(epoch FROM started-scheduled_for)),0)
 FROM runs r FULL JOIN audit a ON a.run_id=r.id LEFT JOIN effects f ON f.run_id=r.id LEFT JOIN jobs j ON j.id=r.job_id`, deadline).Scan(&total, &bad, &missing, &expired, &rejected, &lag)
	if e != nil {
		return e
	}
	fmt.Printf("expected=%d runs=%d invalid=%d missing_jobs=%d expired=%d stale_rejected=%d p99_ms=%.2f deadline=%s\n", expected, total, bad, missing, expired, rejected, lag*1000, deadline)
	if total != expected || bad+missing != 0 {
		return errInvariant
	}
	return nil
}
