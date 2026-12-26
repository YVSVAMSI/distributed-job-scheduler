"""Read-only samples of the private scale.py clusters. Pass two live logs."""
import os, re, subprocess as sp, sys, time
from pathlib import Path
def query(log,q):
    match=re.search("creating directory (/tmp/sched-scale-[a-z0-9_]+)/db ",log.read_text())
    assert match
    return sp.check_output(["psql","-XAtq","-d","postgres","-h",match[1],"-c",q],
        text=True,env={**os.environ,"PGOPTIONS":"-c default_transaction_read_only=on"}).strip()
print("python3 -u scripts/sample-spike.py",*sys.argv[1:])
print("UTC|mode|transactions|blocks_read|blocks_hit|temp_bytes|deadlocks|database_bytes")
logs=list(map(Path,sys.argv[1:]))
while logs:
    for log in list(logs):
        assert log.stem in ("spike","fair","sustain")
        if "server stopped" in log.read_text():
            logs.remove(log)
            continue
        print(query(log,f"""select now() at time zone 'utc','{log.stem}',xact_commit,blks_read,blks_hit,
            temp_bytes,deadlocks,pg_database_size(datname) from pg_stat_database where datname='postgres'"""))
    if logs:
        time.sleep(30)
