package main

import (
	"database/sql"
	"fmt"
	"github.com/lib/pq"
	"time"
)

// Only opt into plan reuse after measuring the actual queue distribution.
// A generic PostgreSQL plan can behave poorly as an empty queue fills.
func (s Store) schedulerPlan() (*sql.Stmt, error) {
	switch env("PREPARE_CLAIMS", "off") {
	case "off":
		return nil, nil
	case "on":
		return s.Prepare(claimSQL)
	default:
		return nil, fmt.Errorf("PREPARE_CLAIMS must be on or off")
	}
}

// Lock tenant and run together. A concurrent poll may skip a busy tenant.
func (s Store) claimOwned(g grants) (c Claim, err error) {
	return s.claimPrepared(g, nil)
}
func (s Store) claimPrepared(g grants, stmt *sql.Stmt) (c Claim, err error) {
	window, e := time.ParseDuration(env("AGING_WINDOW", "30s"))
	if e != nil || window < time.Microsecond {
		return c, fmt.Errorf("invalid AGING_WINDOW")
	}
	args := []any{pq.Array(g.shards), s.lease.Milliseconds(), pq.Array(g.epochs), window.Microseconds()}
	if stmt != nil {
		err = stmt.QueryRow(args...).Scan(&c.ID, &c.Token)
	} else {
		err = s.QueryRow(claimSQL, args...).Scan(&c.ID, &c.Token)
	}
	return
}

// Every aged row ties the highest priority and predates all fresh rows.
// Separate ordered probes avoid sorting a tenant's entire queue.
const claimSQL = `
WITH held AS (SELECT * FROM unnest($1::int[],$3::bigint[]) AS grants(shard,epoch)), candidate AS MATERIALIZED (
 SELECT t.name,r.id,e.epoch FROM tenants t
 CROSS JOIN LATERAL (
  SELECT coalesce(
   (SELECT id FROM runs WHERE tenant=t.name AND state='pending' AND shard=ANY($1)
    AND available<=now()-$4*interval '1 microsecond' ORDER BY available,id LIMIT 1),
   (SELECT id FROM runs WHERE tenant=t.name AND state='pending' AND shard=ANY($1)
    AND available<=now() ORDER BY priority DESC,available,id LIMIT 1)
  ) AS id OFFSET 0
 ) p JOIN runs r ON r.id=p.id AND r.state='pending' AND r.available<=now()
 JOIN held h ON h.shard=r.shard JOIN shard_epochs e ON e.shard=h.shard AND e.epoch=h.epoch
 WHERE t.next_slot<=now()
 ORDER BY t.served,t.name LIMIT 1 FOR UPDATE OF t,r SKIP LOCKED FOR SHARE OF e
), permit AS (
 UPDATE tenants t SET next_slot=clock_timestamp()+interval '1 second'/rate,
 served=clock_timestamp() FROM candidate c WHERE t.name=c.name AND t.next_slot<=now() RETURNING c.id,c.epoch
)
UPDATE runs SET shard_epoch=permit.epoch,fencing_token=fencing_token+1,attempt=attempt+1,state='leased',
lease_expiry=clock_timestamp()+$2*interval '1 ms' FROM permit
WHERE runs.id=permit.id AND state='pending' RETURNING runs.id,fencing_token`
