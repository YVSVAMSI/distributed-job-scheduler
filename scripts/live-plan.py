"""Observe the full production claim during scale.py fair loading, before admission."""
import re, subprocess as sp
from pathlib import Path
log=Path("docs/evidence/fair.txt").read_text()
host=re.search("creating directory (/tmp/sched-scale-[a-z0-9_]+)/db ",log)[1]
assert "server stopped" not in log and "hot_pending" not in log
claim=Path("claim.go").read_text().split('const claimSQL = `')[1].split('`')[0]
print("python3 -u scripts/live-plan.py",sp.check_output(["git","rev-parse","HEAD"],text=True).strip())
# A repeatable snapshot makes the reported population match the plan.
q=f"""BEGIN ISOLATION LEVEL REPEATABLE READ;
SET LOCAL lock_timeout='500ms';
SET LOCAL statement_timeout='30s';
SELECT count(*) AS pending FROM runs WHERE state='pending';
PREPARE probe(int[],bigint,bigint[],bigint) AS {claim};
EXPLAIN (ANALYZE, BUFFERS) EXECUTE probe('{{{','.join(map(str,range(64)))}}}',10000,array_fill(0::bigint,ARRAY[64]),30000000);
ROLLBACK;"""
sp.run(["psql","-X","-v","ON_ERROR_STOP=1","-h",host,"-d","postgres","-c",q],check=True)
