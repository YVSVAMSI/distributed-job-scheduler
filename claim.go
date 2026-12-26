package main

import "github.com/lib/pq"

// Lock tenant and run together. A concurrent poll may skip a busy tenant.
func (s Store) take(shards []int) (c Claim, err error) {
	err = s.QueryRow(`
WITH candidate AS MATERIALIZED (
 SELECT t.name,r.id FROM tenants t
 CROSS JOIN LATERAL (
  SELECT id FROM runs WHERE tenant=t.name AND state='pending' AND available<=now()
   AND ($1::int[] IS NULL OR shard=ANY($1))
  ORDER BY priority DESC,available,id LIMIT 1
 ) p JOIN runs r ON r.id=p.id AND r.state='pending' AND r.available<=now()
 WHERE t.next_slot<=now()
 ORDER BY t.served,t.name LIMIT 1 FOR UPDATE OF t,r SKIP LOCKED
), permit AS (
 UPDATE tenants t SET next_slot=clock_timestamp()+interval '1 second'/rate,
 served=clock_timestamp() FROM candidate c WHERE t.name=c.name AND t.next_slot<=now() RETURNING c.id
)
UPDATE runs SET fencing_token=fencing_token+1,attempt=attempt+1,state='leased',
lease_expiry=clock_timestamp()+$2*interval '1 ms' FROM permit
WHERE runs.id=permit.id AND state='pending' RETURNING runs.id,fencing_token`, pq.Array(shards), s.lease.Milliseconds()).Scan(&c.ID, &c.Token)
	return
}
