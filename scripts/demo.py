"""Isolated native run. Requires a libpq keyword DATABASE_URL and etcd on PATH."""
import argparse, concurrent.futures, json, os, pathlib, random, signal, socket
import subprocess as sp
import time, urllib.request, uuid

p = argparse.ArgumentParser()
p.add_argument("--toxiproxy", help="path to toxiproxy-server")
p.add_argument("--bench", action="store_true")
p.add_argument("--nodes", type=int, default=3, help="processes per role")
p.add_argument("--jobs", type=int, default=120)
p.add_argument("--seed", type=int, default=7)
args = p.parse_args()
rng = random.Random(args.seed)
binary = os.getenv("BINARY", "./scheduler")
ns = "demo_" + uuid.uuid4().hex[:12]
folder = pathlib.Path(".local") / ns
folder.mkdir(parents=True)
env = os.environ.copy()
base = env["DATABASE_URL"]
if "://" in base:
    raise SystemExit("use keyword DATABASE_URL e.g. host=localhost dbname=postgres")
def sql(q, url=None):
    return sp.check_output(["psql", url or env["DATABASE_URL"], "-XAtq", "-v", "ON_ERROR_STOP=1", "-c", q], text=True).strip()

def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return "127.0.0.1:" + str(s.getsockname()[1])
procs = []
def spawn(name, cmd, **kw):
    with (folder / name).open("w") as log:
        proc = sp.Popen(cmd, env={**env, **kw}, stdout=log, stderr=log)
    procs.append(proc)
    return proc

def wait(test, timeout=15):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if test():
                return
        except OSError:
            pass
        time.sleep(.08)
    raise RuntimeError(f"timeout, inspect {folder}")

api = "http://" + port()
def submit(i):
    body = {"tenant": f"t{i%8}", "max_attempts": 20,
            "payload": {"text": str(i), "duration_ms": 0 if args.bench else 1600}}
    req = urllib.request.Request(api + "/jobs", json.dumps(body).encode(), {"Content-Type":"application/json"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.load(resp)["id"]

sql("create schema " + ns, base)
env["DATABASE_URL"] += " options=-csearch_path=" + ns
client, peer = "http://" + port(), "http://" + port()
env.update(ETCD_ENDPOINTS=client, LEASE_MS="1200", SLOTS="64")
try:
    sp.run([binary,"migrate"], env=env, check=True)
    spawn("etcd.log", ["python3", str(pathlib.Path(__file__).with_name("etcd-member.py")),
                       str(folder / "data"), client, peer])
    wait(lambda: urllib.request.urlopen(client+"/health",timeout=1).status==200)
    spawn("api.log",[binary,"api"],LISTEN=api[7:])
    wait(lambda: urllib.request.urlopen(api+"/metrics",timeout=1).status==200)
    workers, schedulers = [], []
    if args.toxiproxy:
        control = port()
        spawn("proxy.log",[args.toxiproxy,"-host","127.0.0.1","-port",control.split(":")[1]])
        proxy = "http://" + control + "/proxies"
        wait(lambda: urllib.request.urlopen(proxy,timeout=1).status==200)
        def post(path, data):
            req = urllib.request.Request(proxy+path,json.dumps(data).encode(),{"Content-Type":"application/json"})
            urllib.request.urlopen(req,timeout=2).close()
    for i in range(args.nodes):
        addr = port()
        endpoint = addr
        if args.toxiproxy:
            endpoint = port()
            post("",dict(name=f"w{i}",listen=endpoint,upstream=addr))
        skew = "0s" if args.bench else ("2h" if i%2 else "-2h")
        workers.append(spawn(f"w{i}",[binary,"worker"],LISTEN=addr,ADVERTISE=endpoint,WORKER_CLOCK_OFFSET=skew))
        schedulers.append(spawn(f"s{i}",[binary,"scheduler"],NODE_ID=f"s{i}"))
    wait(lambda: any("rebalanced "+str(args.nodes) in f.read_text() for f in folder.glob("s[0-9]*")))
    time.sleep(.6)
    start = time.monotonic()
    with concurrent.futures.ThreadPoolExecutor(12) as pool:
        ids = set(pool.map(submit,range(args.jobs)))
    assert len(ids)==args.jobs
    (folder/"submitted.txt").write_text("\n".join(sorted(ids)))
    print(ns, "submitted", len(ids), flush=True)
    if not args.bench:
        assert args.nodes>=3
        wait(lambda: int(sql("select count(*) from runs where state='running'"))>=min(args.jobs,90))
        leader = next(i for i in range(args.nodes) if "leader s" in (folder/f"s{i}").read_text())
        paused,killed = rng.sample(workers,2)
        paused.send_signal(signal.SIGSTOP)
        killed.kill()
        schedulers[leader].kill()
        print("SIGKILL leader",leader,"and worker",killed.pid,"SIGSTOP",paused.pid,flush=True)
        if args.toxiproxy:
            survivor = next(i for i,w in enumerate(workers) if w not in (paused,killed))
            path = f"/w{survivor}"
            post(path,dict(enabled=False))
            print("Partition",path,flush=True)
            time.sleep(1.7)
            post(path,dict(enabled=True))
            time.sleep(1.3)
        else:
            time.sleep(3)
        paused.send_signal(signal.SIGCONT)
        print("SIGCONT",paused.pid,flush=True)
    deadline = sql("select clock_timestamp()+interval '30 seconds'")
    wait(lambda: int(sql("select count(*) from runs where state='done'"))==args.jobs,30)
    elapsed = time.monotonic()-start
    assert set(sql("select job_id from runs").splitlines())==ids
    assert int(sql("select count(*) from effects f join runs r on r.id=f.run_id join jobs j on j.id=r.job_id where f.result=j.payload->>'text'"))==args.jobs
    print(f"elapsed={elapsed:.3f}s throughput={args.jobs/elapsed:.1f}/s",flush=True)
    checker = [binary, "check", "--manifest", str(folder/"submitted.txt")]
    if not args.bench:
        checker += ["--expect-rejections", "1"]
    sp.run(checker,env={**env,"EXPECTED":str(args.jobs),"DEADLINE":deadline},check=True)
    if not args.bench:
        assert int(sql("select count(*) from events where kind='expired'"))>0
        assert int(sql("select count(*) from effects join runs on runs.id=run_id where abs(extract(epoch from worker_time-finished))>7000"))==args.jobs
finally:
    for proc in reversed(procs):
        if proc.poll() is None:
            # A suspended fault target must resume before normal shutdown.
            if not args.bench and proc is locals().get("paused"):
                proc.send_signal(signal.SIGCONT)
            proc.terminate()
        proc.wait()
    print("Retained SQL schema and logs:",ns,folder)
