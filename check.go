package main

import (
	"errors"
	"flag"
	"fmt"
	"github.com/lib/pq"
	"os"
	"strconv"
	"strings"
)

var errInvariant = errors.New("invariant violation")

func (s Store) checkArgs(args []string) error {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	file := fs.String("manifest", "", "submitted job UUIDs, one per line")
	minimum := fs.Int("expect-rejections", 0, "minimum lower-token rejections")
	if e := fs.Parse(args); e != nil {
		return e
	}
	if fs.NArg() != 0 || *minimum < 0 {
		return fmt.Errorf("invalid checker arguments")
	}
	var ids []string
	if *file != "" {
		b, e := os.ReadFile(*file)
		if e != nil {
			return e
		}
		ids = strings.Fields(string(b))
		if len(ids) == 0 {
			return fmt.Errorf("empty submission manifest")
		}
	}
	expected, e := strconv.Atoi(env("EXPECTED", strconv.Itoa(max(1, len(ids)))))
	if e != nil || expected < 1 {
		return fmt.Errorf("invalid EXPECTED")
	}
	return s.audit(expected, env("DEADLINE", "infinity"), ids, *minimum)
}

func (s Store) check(expected int, deadline string) error {
	return s.audit(expected, deadline, nil, 0)
}

// Audit a quiescent success-only cohort in one MVCC snapshot.
func (s Store) audit(expected int, deadline string, ids []string, minimum int) error {
	var total, bad, missing, expired, rejected, absent int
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
 (SELECT count(*) FROM unnest($2::uuid[]) submitted(id)
 WHERE NOT EXISTS(SELECT 1 FROM runs m WHERE m.job_id=submitted.id AND m.state='done')),
 coalesce(sum(expired),0),coalesce(sum(rejected),0),
 coalesce(percentile_cont(.99) WITHIN GROUP(ORDER BY extract(epoch FROM started-scheduled_for)),0)
 FROM runs r FULL JOIN audit a ON a.run_id=r.id LEFT JOIN effects f ON f.run_id=r.id LEFT JOIN jobs j ON j.id=r.job_id`, deadline, pq.Array(ids)).Scan(&total, &bad, &missing, &absent, &expired, &rejected, &lag)
	if e != nil {
		return e
	}
	fmt.Printf("expected=%d runs=%d invalid=%d missing_jobs=%d manifest_missing=%d expired=%d stale_rejected=%d p99_ms=%.2f deadline=%s\n", expected, total, bad, missing, absent, expired, rejected, lag*1000, deadline)
	if total != expected || bad+missing+absent != 0 || rejected < minimum {
		return errInvariant
	}
	return nil
}
