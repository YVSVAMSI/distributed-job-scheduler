package main

import "github.com/lib/pq"

// Lock tenant and run together. A concurrent poll may skip a busy tenant.
func (s Store) claimOwned(g grants) (c Claim, err error) {
	err = s.QueryRow(`
WITH held AS (SELECT * FROM unnest($1::int[],$3::bigint[]) AS grants(shard,epoch)), candidate AS MATERIALIZED (
 SELECT t.name,r.id,e.epoch FROM tenants t
 CROSS JOIN LATERAL (
  SELECT id FROM runs WHERE tenant=t.name AND state='pending' AND available<=now()
   AND shard=ANY($1)
  ORDER BY priority DESC,available,id LIMIT 1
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
WHERE runs.id=permit.id AND state='pending' RETURNING runs.id,fencing_token`, pq.Array(g.shards), s.lease.Milliseconds(), pq.Array(g.epochs)).Scan(&c.ID, &c.Token)
	return
}
