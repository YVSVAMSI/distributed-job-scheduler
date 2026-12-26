"""Check the HTTP commit/ack gap against an independently durable receiver."""
import http.server, json, os, pathlib, sqlite3, subprocess as sp, tempfile, threading
from delivery import deliver

def sql(q):
    return sp.check_output(["psql",os.environ["DATABASE_URL"],"-XAtq","-v","ON_ERROR_STOP=1","-c",q],text=True).strip()
class Receiver(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body=self.rfile.read(int(self.headers["Content-Length"]))
        key=self.headers["Idempotency-Key"]
        assert key==str(json.loads(body)["run_id"])
        with sqlite3.connect(path) as db:
            db.execute("insert or ignore into accepted values (?,?)",(key,body))
            assert db.execute("select body from accepted where key=?",(key,)).fetchone()[0]==body
        calls.append(key)
        if len(calls)==1:
            self.close_connection=True
            return
        self.send_response(204)
        self.end_headers()

print("bash scripts/private-db.sh python3 -u scripts/test-delivery.py",sp.check_output(["git","rev-parse","HEAD"],text=True).strip())
with tempfile.TemporaryDirectory() as d:
    path=pathlib.Path(d)/"receiver.db"
    with sqlite3.connect(path) as db:
        db.execute("create table accepted(key text primary key,body blob)")
    calls=[]
    sp.run(["go","run",".","migrate"],check=True)
    # A committed fixture matching the shape produced by Store.report.
    sql("""with j as (insert into jobs(tenant) values('trial') returning id),
        r as (insert into runs(job_id,tenant,scheduled_for,available,state,fencing_token,finished)
        select id,'trial',now(),now(),'done',2,now() from j returning id)
        insert into effects select id,2,'example',now() from r""")
    with http.server.HTTPServer(("127.0.0.1",0),Receiver) as server:
        threading.Thread(target=server.serve_forever,daemon=True).start()
        try:
            for attempt in range(3):
                try:
                    count=deliver(server.server_port)
                    assert count==[None,1,0][attempt]
                    print("attempt",attempt+1,"acknowledged",count)
                except ConnectionError:
                    assert attempt==0
                    print("receiver committed then disconnected before ack")
        finally:
            server.shutdown()
    assert len(calls)==2 and len(set(calls))==1
    with sqlite3.connect(path) as db:
        assert db.execute("select count(*) from accepted").fetchone()[0]==1
    print("PASS HTTP requests=2 distinct_effects=1")
