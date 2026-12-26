"""Relay a batch of committed database effects to one trusted loopback receiver.

The receiver must durably deduplicate Idempotency-Key within this database.
Retry by calling deliver again. Never mark an ambiguous request acknowledged.
"""
import http.client, json, os, subprocess

def deliver(port):
    def query(sql):
        return subprocess.check_output(["psql",os.environ["DATABASE_URL"],"-XAtq",
            "-v","ON_ERROR_STOP=1","-c",sql],text=True).strip()
    rows=query("""create table if not exists delivery_receipts(
        run_id bigint primary key references effects, delivered_at timestamptz default now());
        select row_to_json(e) from (select run_id, token, result from effects f
        where not exists(select 1 from delivery_receipts a where a.run_id=f.run_id)
        order by run_id limit 100) e""")
    accepted=0
    for body in rows.splitlines():
        run=int(json.loads(body)["run_id"])
        conn=http.client.HTTPConnection("127.0.0.1",int(port),timeout=5)
        try:
            conn.request("POST","/effects",body.encode(),{"Content-Type":"application/json",
                                                        "Idempotency-Key":str(run)})
            response=conn.getresponse()
            if response.status not in (200,201,204):
                raise RuntimeError(f"unacknowledged run {run}: HTTP {response.status}")
            query(f"insert into delivery_receipts(run_id) values({run}) on conflict do nothing")
            accepted+=1
        finally:
            conn.close()
    return accepted
