"""Run from repository root. All data and services belong to a private local lab."""
import argparse, os, pathlib, socket, subprocess as sp, tempfile, time, urllib.request

parser = argparse.ArgumentParser()
parser.add_argument("mode", choices=["spike","fair","sustain","sustain-four","test"])
mode = parser.parse_args().mode
n = dict(spike=1000000, fair=5000000, sustain=200000, test=500)["sustain" if mode=="sustain-four" else mode]
schedulers = 1 if mode=="fair" else 2
workers = 6
env = dict(os.environ, DB_POOL="6", SLOTS="64", LEASE_MS="10000", AGING_WINDOW="30s",
           WORKER_CLOCK_OFFSET="0s", OTEL_EXPORTER_OTLP_ENDPOINT="")
def run(*cmd):
    sp.run(cmd,env=env,check=True)
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return "127.0.0.1:"+str(s.getsockname()[1])
def sql(q):
    return sp.check_output(["psql",env["DATABASE_URL"],"-XAtq","-v","ON_ERROR_STOP=1","-c",q],text=True).strip()
def spawn(name,*cmd,**extra):
    with (root/name).open("w") as out:
        p = sp.Popen(cmd,env={**env,**extra},stdout=out,stderr=out)
    processes.append((name,p))
def wait(f,seconds=25,interval=.1):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        for name,p in processes:
            if p.poll() is not None:
                raise RuntimeError((root/name).read_text()[-2000:])
        try:
            if f():
                return
        except OSError:
            pass
        time.sleep(interval)
    raise TimeoutError("lab timeout")
def progress():
    done=int(sql("select count(*) from effects"))
    print("elapsed_s=%.2f effects=%d"%(time.monotonic()-start,done), flush=True)
    return done==n
def measure():
    global start
    run(binary,"migrate")
    print("postgres",sql("select version(),current_setting('fsync'),current_setting('synchronous_commit')"))
    print(f"bulk jobs={n} schedulers={schedulers} workers={workers} DB_POOL=6 SLOTS=64 LEASE_MS=10000 AGING_WINDOW=30s")
    hot = mode=="fair"
    groups=4 if mode=="sustain-four" else 8
    print("tenants=",2 if hot else groups,sep="")
    tenant = "'hot'" if hot else f"'t'||(i%{groups})"
    # Bound trigger queues per transaction. A common due time precedes admission.
    for lo in range(1,n+1,50000):
        hi=min(lo+49999,n)
        sql(f"""insert into jobs(id,tenant,priority,payload)
          select md5(i::text)::uuid,{tenant},{9 if hot else 0},jsonb_build_object('text',i::text)
          from generate_series({lo},{hi}) i""")
    due=sql("select clock_timestamp()+interval '100 seconds'" if mode=="spike" else "select clock_timestamp()")
    for lo in range(1,n+1,50000):
        hi=min(lo+49999,n)
        sql(f"""insert into runs(job_id,tenant,priority,shard,scheduled_for,available)
            select md5(i::text)::uuid,{tenant},{9 if hot else 0},get_byte(uuid_send(md5(i::text)::uuid),0)%64,
            '{due}','{due}' from generate_series({lo},{hi}) i""")
        if hi%250000==0:
            print("loaded",hi,flush=True)
    for table in ("jobs","runs","tenants"):
        sql("analyze "+table)
    count,times=sql("select count(*),count(distinct scheduled_for) from runs where state='pending'").split("|")
    print(f"due={count} distinct_times={times} timestamp={due}")
    assert (count,times)==(str(n),"1")
    client,peer="http://"+port(),"http://"+port()
    env["ETCD_ENDPOINTS"]=client
    spawn("etcd","python3","scripts/etcd-member.py",str(root/"etcd.data"),client,peer)
    wait(lambda: urllib.request.urlopen(client+"/health",timeout=1).status==200)
    api=port()
    spawn("api",binary,"api",LISTEN=api)
    def scrape():
        t=time.monotonic()
        with urllib.request.urlopen("http://"+api+"/metrics",timeout=60) as r:
            print("scrape_ms=%.2f"%((time.monotonic()-t)*1000),r.read().decode(),flush=True)
        return True
    wait(scrape)
    for i in range(schedulers):
        spawn(f"s{i}",binary,"scheduler",NODE_ID=f"s{i}")
    wait(lambda:any("rebalanced "+str(schedulers) in f.read_text() for f in root.glob("s[0-9]")))
    if hot:
        print("hot_pending="+sql("select count(*) from runs where tenant='hot' and priority=9 and state='pending'"))
        with urllib.request.urlopen("http://"+api+"/jobs",b'{"tenant":"small","priority":0}',timeout=5) as r:
            print("submitted",r.read().decode())
    else:
        with (root/"ids").open("w") as out:
            sp.run(["psql",env["DATABASE_URL"],"-XAtq","-c",f"select md5(i::text)::uuid from generate_series(1,{n}) i"],stdout=out,check=True)
    if mode=="spike":
        remaining=float(sql(f"select extract(epoch from '{due}'::timestamptz-clock_timestamp())"))
        print("seconds_before_release",remaining)
        if remaining<5:
            raise RuntimeError("insufficient lead time for synchronized release")
    else:
        remaining=0
    start=time.monotonic()+remaining
    for i in range(workers):
        addr=port()
        spawn(f"w{i}",binary,"worker",LISTEN=addr,ADVERTISE=addr)
    if hot:
        wait(lambda:sql("select count(*) from effects e join runs r on r.id=e.run_id where r.tenant='small'")=="1",30)
        lag=sql("select extract(epoch from started-scheduled_for)*1000 from runs where tenant='small'")
        print("small_effects=1 small_start_ms="+lag)
        assert 0<=float(lag)<30000
        return
    time.sleep(max(0,start-time.monotonic()))
    wait(progress,5400,10 if n>500 else .2)
    elapsed=time.monotonic()-start
    print(f"drain_seconds={elapsed:.3f} completed_per_second={n/elapsed:.2f}")
    print("10s_window_from_first_finish|completed")
    print(sql("select floor(extract(epoch from finished-(select min(finished) from runs))/10),count(*) from runs group by 1 order by 1"))
    scrape()
    env["EXPECTED"]=str(n)
    run(binary,"check","--manifest",str(root/"ids"))

print("revision="+sp.check_output(["git","rev-parse","HEAD"],text=True).strip())
print("command=python3 -u scripts/scale.py",mode,time.strftime("%Y-%m-%dT%H:%M:%SZ",time.gmtime()))
run("uname","-srm")
if os.uname().sysname=="Darwin":
    run("sysctl","machdep.cpu.brand_string","hw.memsize")
run("go","version")
run("etcd","--version")
processes=[]
with tempfile.TemporaryDirectory(prefix="sched-scale-",dir="/tmp") as tmp:
    root=pathlib.Path(tmp)
    binary=str(root/"scheduler")
    db=tmp+"/db"
    env["DATABASE_URL"]=f"host={tmp} dbname=postgres sslmode=disable"
    run("go","build","-o",binary,".")
    run("initdb","-D",db,"-A","trust","-E","UTF8")
    run("pg_ctl","-D",db,"-o",f"-k {tmp} -h '' -c max_wal_size=2GB","-l",tmp+"/postgres.log","start")
    try:
        measure()
    finally:
        for _,p in reversed(processes):
            if p.poll() is None:
                p.terminate()
            p.wait()
        run("pg_ctl","-D",db,"-m","fast","stop")
print("PASS",mode)
