"""Submit a retrying parent and dependent child through a running API."""
import json
import sys
import time
import urllib.request

url = (sys.argv[1] if len(sys.argv)>1 else "http://localhost:8080") + "/jobs"

def request(path="", body=None, method=None):
    data = json.dumps(body).encode() if body else None
    req = urllib.request.Request(url+path,data,{"Content-Type":"application/json"},method=method)
    with urllib.request.urlopen(req,timeout=5) as res:
        if res.status!=204:
            return json.load(res)

a = request(body={"tenant":"lab","payload":{"text":"parent","fail_first":1}})["id"]
b = request(body={"tenant":"lab","payload":{"text":"child"},"depends_on":[a]})["id"]
for _ in range(60):
    child = request("/"+b)["runs"][0]
    if child["state"]=="done":
        parent = request("/"+a)["runs"][0]
        assert parent["attempt"]>=2 and parent["state"]=="done"
        assert child["result"]=="child" and child["started"]>=parent["finished"]
        print("PASS",a,"->",b,"parent attempts",parent["attempt"])
        break
    time.sleep(.5)
else:
    raise RuntimeError(child)
cron = request(body={"tenant":"lab","cron":"30 2 * * *","timezone":"Europe/Berlin"})["id"]
request("/"+cron,method="DELETE")
assert request("/"+cron)["cancelled"]
print("PASS cron cancellation",cron)
