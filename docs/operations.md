# Operating and testing the local scheduler

## Authenticated profile

Default Compose and kind remain development fixtures. For application traffic on a trusted private network, mount a different credential directory in each service. Set `SCHEDULER_TLS_DIR` for the API, schedulers and workers together. Each directory contains `ca.pem`, `cert.pem` and `key.pem`. An explicitly configured empty, unreadable or incomplete directory fails startup. With the variable absent the service uses plaintext.

Use a dedicated private issuing CA. Only administrators should be able to assign certificate subjects. Never allow tenants to select their own roles, server SANs or other tenants' names.

| Identity | Certificate and authorization |
|---|---|
| API | Server certificate valid for the client-facing DNS name or IP |
| HTTP caller | Client certificate with Common Name `tenant:<exact tenant>` for submission, reads and cancellation |
| Monitor | Client certificate with Common Name `monitor` for metrics |
| Scheduler | Client certificate with Common Name `scheduler` for Execute |
| Worker | Server certificate with Common Name `worker` and SAN matching its advertised address |

Use a file readable only by the service identity for `DATABASE_URL_FILE`. It takes precedence over `DATABASE_URL`. Protect backups and use a PostgreSQL DSN that verifies server identity. Restart services to pick up replacement credentials. This profile does not configure etcd authentication, rotate secrets, provide certificate revocation or secure the stock demo volumes. A trusted control plane and database are still required. Provision monitoring client credentials separately if enabling TLS.

[The local mTLS exercise](evidence/secure-smoke.txt) uses ephemeral test certificates, isolated PostgreSQL, a loopback etcd member and actual application processes. [Race tests](evidence/tests-bca3053.txt) also check denial of cross-tenant cancellation and mismatched submission bodies.

## Effects and retries

The [optional batch relay](../scripts/delivery.py) reads committed effects and sends them to one trusted loopback receiver. It records a receipt only after acknowledgment. Run IDs are unique within a database. Do not mix independent ID namespaces at a receiver. A lost acknowledgment causes redelivery. The [receiver exercise](evidence/delivery.txt) uses a separate SQLite primary key, closes the first connection after commit and verifies deduplication after retry. This fixture starts from a seeded committed effect. It does not execute arbitrary uploaded code or deploy a webhook service.

## Recovery and history

[The isolated drill](../scripts/recovery.py) blocks a cron cursor update after enqueue, stops that scheduler and terminates its blocked database session. The transaction rolls back. Another scheduler materializes the occurrence. The drill then takes two members of a local three-member etcd cluster offline, requires a linearizable read to fail and checks that work submitted through SQL remains pending. It restores quorum and restarts application processes.

During an active run the drill checks replay through a captured WAL position, stops the old primary, promotes a standby and restarts clients with a new socket. The checker validates the replayed run and then a separate logical restore. [Transcript](evidence/recovery-current.txt). The old cron timestamp is deliberately backdated. Its reported lag is unsuitable for performance comparison.

For operational recovery, fence the old primary before promotion and establish a single writable endpoint. Verify replica position, redirect all clients, reconcile external effects against the destination ledger and check an isolated manifest before resuming normal traffic. A lagging replica can lose committed effects or reuse IDs. This exercise provides no zero-loss guarantee for asynchronous failover. The live database retains run and event history. Keep archives with their manifests, database identity and dedupe records. No automatic deletion is enabled. Removing history independently can invalidate audits and idempotency.

## Monitoring

[Prometheus rule tests](evidence/operations.txt) use synthetic firing and recovery sequences. The [rules](../deploy/alerts.yml) are example thresholds, not measured service objectives. Notification routing and paging are site-specific. The [telemetry test](evidence/telemetry-current.txt) checks the Jaeger parent chain and executes the provisioned dashboard queries through Grafana. It does not check pixel rendering. A full historical histogram scan remains part of a scrape.

The [optional worker HPA](../deploy/worker-hpa.yaml) uses raw CPU and requires the Kubernetes resource metrics API. [Server dry run](evidence/hpa.txt) validates the manifest in the default namespace. The existing local cluster did not advertise that API. Actual replica growth and shrinkage were not tested. Set limits based on available database connections and service time before enabling it.

## Reproduction

Run in a disposable checkout with Go, PostgreSQL binaries, Python, etcd and etcdctl on PATH. Certificate generation uses OpenSSL. Docker checks need free local Compose ports. The recovery drill stops its own processes and promotes only its own temporary standby. The kind check temporarily starts the existing local lab if stopped and restores that state.

```sh
bash scripts/private-db.sh make evidence
bash scripts/private-db.sh python3 -u scripts/secure-smoke.py
bash scripts/private-db.sh python3 -u scripts/test-delivery.py
python3 -u scripts/recovery.py
python3 -u scripts/telemetry.py
bash scripts/operations-check.sh
bash scripts/hpa-check.sh
python3 scripts/verify-extended.py
```

With explicit permission to interrupt the local test processes, run `TOXIPROXY=.local/bin/server bash scripts/private-db.sh bash scripts/chaos-series.sh`. Its [logs](evidence/chaos-series.txt) include the selected seeds and rejection counts. It uses diagnostic clock offsets. No host clock adjustment, remote deployment or multi-region test is involved.
