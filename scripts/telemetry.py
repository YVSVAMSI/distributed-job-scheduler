"""Exercise real Jaeger, Prometheus and the provisioned Grafana datasource."""
import json, subprocess as sp, time, urllib.request, uuid

project="verify"+uuid.uuid4().hex[:10]
compose=["docker","compose","-p",project]
def get(port,path,body=None):
    req=urllib.request.Request("http://127.0.0.1:"+str(port)+path,
        None if body is None else json.dumps(body).encode(),{"Content-Type":"application/json"})
    with urllib.request.urlopen(req,timeout=8) as r:
        return json.load(r)
def wait(check):
    end=time.monotonic()+100
    while time.monotonic()<end:
        try:
            if check():
                return
        except OSError:
            pass
        time.sleep(2)
    raise TimeoutError(check.__name__)
def traces():
    for trace in get(16686,"/api/traces?service=scheduler-api&limit=50")["data"] or []:
        spans={s["operationName"]:s for s in trace["spans"]}
        names=["submit","dispatch","execute and commit"]
        if not all(n in spans for n in names):
            continue
        for parent,child in zip(names,names[1:]):
            assert any(ref["spanID"]==spans[parent]["spanID"] for ref in spans[child]["references"])
        print("trace",trace["traceID"]," -> ".join(names))
        for name in names:
            print(name,spans[name]["spanID"],spans[name]["references"])
        return True
def dashboard():
    panels=get(3000,"/api/dashboards/uid/scheduler")["dashboard"]["panels"]
    assert len(panels)>=3
    for panel in panels:
        expr=panel["targets"][0]["expr"]
        uid=panel["datasource"]["uid"]
        body={"from":"now-5m","to":"now","queries":[{"refId":"A","expr":expr,
              "datasource":{"type":"prometheus","uid":uid},"range":True,"intervalMs":5000,"maxDataPoints":100}]}
        frames=get(3000,"/api/ds/query",body)["results"]["A"].get("frames",[])
        values=frames[0]["data"]["values"] if frames else []
        if len(values)<2 or not any(v is not None for v in values[-1]):
            return False
        print("Grafana",panel["title"],expr,values[-1][-5:])
    return True
print("python3 -u scripts/telemetry.py",sp.check_output(["git","rev-parse","HEAD"],text=True).strip(),project)
try:
    sp.run(compose+["up","--build","-d"],check=True)
    wait(lambda:get(9090,"/api/v1/query?query=up")["data"]["result"])
    jobs=[get(8080,"/jobs",{"tenant":"trace","payload":{"duration_ms":350}})["id"] for _ in range(100)]
    wait(lambda:all(get(8080,"/jobs/"+i)["runs"][0]["state"]=="done" for i in jobs))
    print("completed",len(jobs))
    wait(traces)
    wait(dashboard)
finally:
    sp.run(compose+["down","-v"],check=True)
print("PASS telemetry")
