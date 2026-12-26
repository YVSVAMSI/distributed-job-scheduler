"""Destructive only inside fresh temporary PostgreSQL and etcd directories."""
import os, pathlib, socket, subprocess as sp, tempfile, time, urllib.request

def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return "http://127.0.0.1:"+str(s.getsockname()[1])

def run(*args):
    sp.run(args,env=env,check=True)

def sql(query,host=None):
    return sp.check_output(["psql","-XAtq","-h",host or active,"-d","postgres",
                            "-v","ON_ERROR_STOP=1","-c",query],text=True).strip()

def spawn(name,*cmd,**extra):
    with (root/name).open("a") as log:
        p=sp.Popen(cmd,stdout=log,stderr=log,env={**env,**extra})
    children.append(p)
    return p

def stop(p):
    if p.poll() is None:
        p.terminate()
    p.wait(timeout=15)

def wait(label,probe,seconds=40):
    start=time.monotonic()
    while time.monotonic()-start<seconds:
        try:
            if probe():
                print(label, "after_s=%.3f"%(time.monotonic()-start))
                return
        except OSError:
            pass
        time.sleep(.1)
    raise RuntimeError(label)

def member(i):
    return spawn("member"+str(i),"etcd","--name",f"n{i}","--data-dir",str(root/f"data{i}"),
                 "--listen-client-urls",clients[i],"--advertise-client-urls",clients[i],
                 "--listen-peer-urls",peers[i],"--initial-advertise-peer-urls",peers[i],
                 "--initial-cluster",",".join(f"n{j}={v}" for j,v in enumerate(peers)))

def healthy(i):
    with urllib.request.urlopen(clients[i]+"/health",timeout=1) as r:
        return r.status==200

def postgres(path,sock):
    run("pg_ctl","-D",path,"-o",f"-k {sock} -h ''","-l",path+".log","start")
    databases.append(path)

def shutdown(path):
    run("pg_ctl","-D",path,"-m","fast","stop")
    databases.remove(path)

def scheduler(name):
    p=spawn(name,binary,"scheduler",NODE_ID=name)
    wait("leader "+name,lambda:"rebalanced 1" in (root/name).read_text())
    return p

def worker(name):
    addr=port()[7:]
    return spawn(name,binary,"worker",LISTEN=addr,ADVERTISE=addr)

def exercise():
    global active
    run("go","build","-o",binary,".")
    run("initdb","-A","trust","-D",primary,"-E","UTF8")
    postgres(primary,active)
    run(binary,"migrate")
    nodes=[member(i) for i in range(3)]
    wait("three healthy etcd members",lambda:all(healthy(i) for i in range(3)))
    a=scheduler("A")
    # The transaction has enqueued a run but has yet to commit the new cursor.
    sql("""create function pause_cursor() returns trigger language plpgsql as $$
           begin perform pg_sleep(60); return NEW; end $$;
           create trigger pause before update of next_at on jobs for each row execute function pause_cursor();
           insert into jobs(tenant,schedule,next_at) values('cron','0 0 1 1 *',date_trunc('year',now()))""")
    wait("cron cursor in flight",lambda:sql("select count(*) from pg_stat_activity where wait_event='PgSleep' and query like 'UPDATE jobs SET next_at%'")=="1")
    stop(a)
    assert sql("select pg_terminate_backend(pid) from pg_stat_activity where wait_event='PgSleep' and query like 'UPDATE jobs SET next_at%'")=="t"
    sql("drop trigger pause on jobs")
    assert sql("select count(*) from runs")=="0"
    print("interrupted cron transaction rolled back")
    b=scheduler("B")
    w=worker("w")
    wait("one cron effect",lambda:sql("select count(*) from effects")=="1")
    stop(nodes[1])
    stop(nodes[2])
    check=sp.run(["etcdctl","--endpoints="+clients[0],"--command-timeout=2s","get","/scheduler/v1/owners"],capture_output=True,text=True)
    print(check.stderr.strip())
    assert check.returncode and "deadline" in check.stderr
    print("quorum unavailable")
    sql("""with j as (insert into jobs(tenant,payload,max_attempts) values('restart','{"duration_ms":6000}',10) returning id)
        insert into runs(job_id,tenant,scheduled_for,available) select id,'restart',now(),now() from j""")
    time.sleep(6)
    assert sql("select state from runs where tenant='restart'")=="pending"
    stop(b)
    stop(w)
    member(1)
    member(2)
    wait("quorum available",lambda:all(healthy(i) for i in range(3)))
    run("pg_basebackup","-h",active,"-D",standby,"-R","-X","stream")
    os.mkdir(tmp+"/replica")
    postgres(standby,tmp+"/replica")
    c=scheduler("C")
    print("leadership restored")
    x=worker("x")
    wait("active attempt",lambda:sql("select state from runs where tenant='restart'")=="running")
    lsn=sql("select pg_current_wal_flush_lsn()")
    wait("standby caught up",lambda:sql(f"select pg_last_wal_replay_lsn()>='{lsn}'::pg_lsn",tmp+"/replica")=="t")
    shutdown(primary)
    stop(c)
    stop(x)
    run("pg_ctl","-D",standby,"promote")
    active=tmp+"/replica"
    env["DATABASE_URL"]="host="+active+" dbname=postgres sslmode=disable"
    assert sql("select pg_is_in_recovery()")=="f"
    print("promoted")
    d=scheduler("D")
    y=worker("y")
    wait("all effects after manual cutover",lambda:sql("select count(*) from effects")=="2")
    stop(d)
    stop(y)
    print(sql("select tenant,state,attempt,fencing_token from runs order by tenant"))
    assert int(sql("select attempt from runs where tenant='restart'"))>=2
    env["EXPECTED"]="2"
    run(binary,"check")
    run("pg_dump","-h",active,"-Fc","-f",tmp+"/backup","postgres")
    run("createdb","-h",active,"restored")
    run("pg_restore","-h",active,"-e","-d","restored",tmp+"/backup")
    env["DATABASE_URL"]="host="+active+" dbname=restored sslmode=disable"
    print("restored backup")
    run(binary,"check")

print("python3 -u scripts/recovery.py",sp.check_output(["git","rev-parse","HEAD"],text=True).strip())
children,databases=[],[]
clients,peers=[port() for _ in range(3)],[port() for _ in range(3)]
with tempfile.TemporaryDirectory(dir="/tmp",prefix="sched-ha-") as tmp:
    active=tmp
    root=pathlib.Path(tmp)
    primary,standby,binary=tmp+"/db",tmp+"/copy",tmp+"/scheduler"
    env=dict(os.environ,ETCD_ENDPOINTS=",".join(clients),DATABASE_URL="host="+tmp+" dbname=postgres sslmode=disable",
             LEASE_MS="3000",OTEL_EXPORTER_OTLP_ENDPOINT="")
    try:
        exercise()
    finally:
        for p in reversed(children):
            stop(p)
        for db in databases.copy():
            shutdown(db)
print("PASS recovery")
