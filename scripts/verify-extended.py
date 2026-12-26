"""Cross-check revision, metrics, recovery and integration evidence on a full checkout."""
from pathlib import Path
import re
import subprocess as sp
import sys

if not __debug__:
    sys.exit("Do not disable Python assertions")
root = Path("docs/evidence")
def verify(script,*args):
    sp.run([sys.executable,"scripts/"+script+".py",*args],check=True)

def read(name):
    return (root/(name+".txt")).read_text()

def same(rev,*inputs):
    sp.run(["git","diff","--exit-code",rev,"--",*inputs],check=True)

verify("check-scale")
verify("check-scale","sustain-four")
verify("check-recovery",root/"recovery-current.txt")
verify("check-telemetry",root/"telemetry-current.txt")
readme=Path("README.md").read_text()
go=["*.go","schema.sql","go.mod","go.sum"]
tests=read("tests-54cfa8a")
same(tests.splitlines()[0].split()[1],*go)
assert "Command: go vet ./..." in tests and "go test -count=1 -race -v" in tests
expected=sorted(n for p in Path(".").glob("*_test.go") for n in re.findall(r"^func (Test\w+)\(",p.read_text(),re.M))
assert expected==sorted(re.findall(r"^--- PASS: (\w+)",tests,re.M))
assert not re.search(r"^--- (FAIL|SKIP)",tests,re.M)
assert re.search(r"^ok\s+scheduler\s",tests,re.M)
print(len(expected),"race tests verified")
for mode in ("spike","fair","sustain","sustain-four"):
    log=read(mode)
    rev=re.search(r"revision=([a-f0-9]{40})",log)[1]
    same(rev,"schema.sql","store.go","check.go","coord.go")
    if mode=="sustain-four":
        same(rev,"scripts/scale.py")
    else:
        sp.run(["git","diff","--exit-code",rev,"8e0696a","--","scripts/scale.py"],check=True)
    if mode.startswith("sustain"):
        sp.run(["git","diff","--exit-code",rev,"ba707e7","--",*go],check=True)
        same(rev,"store.go","schema.sql","coord.go","check.go","main.go","transport.go","observe.go","api.go")
    else:
        # The earlier run predates statement reuse. Verify the exact claim text.
        old=sp.check_output(["git","show",rev+":claim.go"],text=True)
        assert old.split("const claimSQL = ")[1]==Path("claim.go").read_text().split("const claimSQL = ")[1]
    if mode=="fair":
        continue
    if mode=="spike":
        assert float(re.search(r"seconds_before_release ([0-9.]+)",log)[1])>0
    buckets=[int(x) for x in re.findall(r"^\d+\|(\d+)$",log,re.M)]
    total=int(re.search("expected=(\\d+)",log)[1])
    assert sum(buckets)==total
    secs,rate=map(float,re.search(r"drain_seconds=([\d.]+) completed_per_second=([\d.]+)",log).groups())
    assert abs(total/secs-rate)<.1
    assert f"{secs:,.3f} s" in readme and f"{rate:,.2f}/s" in readme.replace(" completions/s","/s")
    lag=float(re.search(r"p99_ms=([0-9.]+)",log)[1])
    assert f"{lag:,.2f} ms" in readme
    print(mode,"completed",total,"in",secs,"seconds at",rate,"per second")
chaos=read("chaos-final")
same(chaos.split("Source ")[1].splitlines()[0],*go,"scripts/demo.py")
assert "PASS chaos series" in chaos
assert chaos.count("SIGKILL leader")==chaos.count("SIGCONT")==chaos.count("Partition /w")==3
assert len(re.findall(r"expected=120 runs=120 invalid=0 missing_jobs=0 manifest_missing=0 expired=[1-9]\d* stale_rejected=[1-9]\d*",chaos))==3
for name,markers in {
    "secure-smoke":["missing client certificate rejected","cross-tenant read 404","PASS mTLS"],
    "delivery":["disconnected before ack","PASS HTTP requests=2 distinct_effects=1"],
    "operations":["SUCCESS: 2 rules found","  SUCCESS\n"],
    "hpa":["worker created (server dry run)"],
    "live-plan":["Update on runs","Execution Time:","ROLLBACK"]
}.items():
    assert all(x in read(name) for x in markers),name
print("Chaos, mutual TLS, HTTP deduplication, rules, HPA dry run and claim plan verified")
for mode in ("sustain","sustain-four"):
    # First bucket starts at first database finish. Drop only the partial tail.
    log=read(mode)
    windows=[(int(i),int(n)) for i,n in re.findall(r"^(\d+)\|(\d+)$",log,re.M)]
    assert [i for i,_ in windows]==list(range(len(windows)))
    full=[n for _,n in windows[:-1]]
    seconds=len(full)*10
    assert f"{sum(full)/seconds:,.2f}/s over {seconds} s" in readme
    print(f"{mode}: first {seconds}s from first finish, {sum(full)} completions, {sum(full)/seconds:.2f}/s, ten-second min={min(full)} max={max(full)}")
