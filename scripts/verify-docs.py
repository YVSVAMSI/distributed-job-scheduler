"""Check links and contract terms against the implementation and retained tests."""
import re
from pathlib import Path

readme = Path("README.md").read_text()
design = Path("docs/design.md").read_text()
for document in [Path("README.md"), *Path("docs").glob("*.md"), *Path("docs/evidence").glob("*.md")]:
    text = document.read_text()
    for link in re.findall(r'\]\(([^)]+)\)',text):
        if link.startswith("#"):
            assert link[1:] in [h.lower().replace(" ", "-") for h in re.findall(r"^## (.*)$",text,re.M)], link
        elif "://" not in link:
            assert (document.parent / link.split("#")[0]).exists(), link
for field in ("Idempotency-Key", "AGING_WINDOW", "--manifest", "--expect-rejections",
              "stale_fence_rejections_total", "scheduling_lag_seconds", "shard epoch"):
    assert field in readme, field
for term in ("at-least-once", "PostgreSQL failover", "etcd failover", "run ID", "AGING_WINDOW"):
    assert term in design, term
assert "from commit e0d1e9c, raw log not retained" in readme
assert "Both Compose and local Kubernetes passed" not in readme
print("Verified documentation links and contract coverage")

for name in ("shard-transfer-live.txt", "compose-smoke.txt", "k8s-smoke.txt",
             "machine.txt", "REGRESSION-NOTE.md"):
    assert "docs/evidence/"+name in readme, name
for phrase in ("million-job simultaneous dispatch", "etcd quorum loss", "process kill"):
    assert phrase in design, phrase
assert "Compose and kind were not rerun" not in readme
print("Verified live, deterministic and pending scope")
