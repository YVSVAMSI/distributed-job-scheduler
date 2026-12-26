package main

import (
	"database/sql"
	_ "embed"
	_ "github.com/lib/pq"
	"time"
)

//go:embed schema.sql
var schema string

type Store struct {
	*sql.DB
	lease time.Duration
}
type Claim struct{ ID, Token int64 }

func (s Store) renew(c Claim, start bool) error {
	from := "running"
	if start {
		from = "leased"
	}
	r, e := s.Exec(`UPDATE runs SET state='running',started=coalesce(started,clock_timestamp()),lease_expiry=clock_timestamp()+$3*interval '1 ms' WHERE id=$1 AND fencing_token=$4 AND state=$2 AND lease_expiry>clock_timestamp() AND EXISTS (SELECT 1 FROM shard_epochs e WHERE e.shard=runs.shard AND e.epoch=runs.shard_epoch FOR SHARE)`, c.ID, from, s.lease.Milliseconds(), c.Token)
	if e != nil {
		return e
	}
	n, e := r.RowsAffected()
	if n == 0 {
		return sql.ErrNoRows
	}
	return e
}

// Diagnostic only. Authority always uses PostgreSQL time.
var workerOffset time.Duration

func (s Store) complete(c Claim, result string) error { return s.report(c, &result) }
func (s Store) fail(c Claim) error                    { return s.report(c, nil) }

// Lock before checking the lease so rejections record the token we observed.
func (s Store) report(c Claim, result *string) error {
	tx, e := s.Begin()
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var token, oldEpoch, currentEpoch int64
	if e = tx.QueryRow("SELECT r.fencing_token,r.shard_epoch,e.epoch FROM runs r JOIN shard_epochs e ON e.shard=r.shard WHERE r.id=$1 FOR UPDATE OF r FOR SHARE OF e", c.ID).Scan(&token, &oldEpoch, &currentEpoch); e != nil {
		return e
	}
	var r sql.Result
	if result == nil {
		r, e = tx.Exec(retrySQL+`r.id=$1 AND r.fencing_token=$2 AND r.shard_epoch=$3 AND r.state='running' AND lease_expiry>clock_timestamp()`, c.ID, c.Token, currentEpoch)
	} else {
		r, e = tx.Exec(`UPDATE runs SET state='done',finished=clock_timestamp(),lease_expiry=NULL WHERE id=$1 AND fencing_token=$2 AND shard_epoch=$3 AND state='running' AND lease_expiry>clock_timestamp()`, c.ID, c.Token, currentEpoch)
	}
	if e != nil {
		return e
	}
	if n, _ := r.RowsAffected(); n == 0 {
		reason := "state_or_expiry"
		if token != c.Token {
			reason = "stale_run_token"
		} else if oldEpoch != currentEpoch {
			reason = "stale_shard_epoch"
		}
		_, e = tx.Exec("INSERT INTO events(run_id,kind,token,current_token,reason) VALUES($1,'rejected',$2,$3,$4)", c.ID, c.Token, token, reason)
		if e != nil {
			return e
		}
		if e = tx.Commit(); e != nil {
			return e
		}
		return sql.ErrNoRows
	}
	if result != nil {
		_, e = tx.Exec("INSERT INTO effects VALUES($1,$2,$3,$4)", c.ID, c.Token, result, time.Now().Add(workerOffset))
		if e != nil {
			return e
		}
	}
	return tx.Commit()
}

// The same budget applies to handler errors and expired dispatches.
const retrySQL = `UPDATE runs r SET
 state=CASE WHEN r.attempt>=j.max_attempts THEN 'dead' ELSE 'pending' END,
 finished=CASE WHEN r.attempt>=j.max_attempts THEN clock_timestamp() END,
 available=clock_timestamp()+interval '100 ms' * power(2,least(9,r.attempt-1))*(0.5+random()),
 lease_expiry=NULL FROM jobs j WHERE r.job_id=j.id AND `

func (s Store) reap() error {
	_, e := s.Exec(retrySQL + `r.id IN (SELECT id FROM runs WHERE state IN ('leased','running') AND lease_expiry<=now() LIMIT 256 FOR UPDATE SKIP LOCKED) AND r.lease_expiry<=now()`)
	return e
}
