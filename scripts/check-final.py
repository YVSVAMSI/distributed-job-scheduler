"""Require every permitted test to run once, without suspension or hidden skips."""
import re
import subprocess
import sys
from pathlib import Path

path = Path(sys.argv[1])
text = path.read_text()
rev = re.search(r"^Commit: ([a-f0-9]{40})$", text, re.M)[1]
assert path.name == f"tests-{rev[:7]}.txt" or path.stem[6:] == subprocess.check_output(
    ["git","rev-parse","--short",rev],text=True).strip()
assert "GOFLAGS=-skip=^TestZombie$" in text
assert "Command: go vet ./..." in text
assert "Command: go test -count=1 -race -v ./..." in text
assert "=== RUN   TestZombie" not in text
assert not re.search(r"^--- (FAIL|SKIP):",text,re.M)
assert re.search(r"^ok\s+scheduler\s",text,re.M)
tests = set()
for file in Path(".").glob("*_test.go"):
    tests.update(re.findall(r"^func (Test\w+)\(",file.read_text(),re.M))
tests.remove("TestZombie")
passed = re.findall(r"^--- PASS: (\w+)",text,re.M)
assert sorted(passed) == sorted(tests), (tests-set(passed),set(passed)-tests)
subprocess.run(["git","diff","--exit-code",rev,"--","*.go","schema.sql","go.mod","go.sum"],check=True)
print(f"{rev}: {len(passed)} passed, 0 failed, 0 skipped; TestZombie excluded")
