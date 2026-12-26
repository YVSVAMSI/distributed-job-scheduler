"""Use bash scripts/private-db.sh python3 -u scripts/secure-smoke.py."""
import json, os, pathlib, socket, ssl, subprocess as sp, tempfile, time, urllib.request, urllib.error

def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0))
        return "127.0.0.1:"+str(s.getsockname()[1])
def openssl(*args):
    sp.run(["openssl",*args],cwd=root,check=True,stderr=sp.PIPE)
def cert(name):
    d=root/name
    d.mkdir()
    (d/"ca.pem").write_bytes((root/"ca.pem").read_bytes())
    openssl("req","-new","-newkey","rsa:2048","-nodes","-subj","/CN="+name,
            "-keyout",d/"key.pem","-out",d/"csr")
    (d/"ext").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage="+
                         ("serverAuth" if name in ("worker","api") else "clientAuth")+"\n")
    openssl("x509","-req","-in",d/"csr","-CA","ca.pem","-CAkey","key","-CAcreateserial",
            "-days","1","-extfile",d/"ext","-out",d/"cert.pem")
def request(role,path,body=None):
    ctx=ssl.create_default_context(cafile=root/"ca.pem")
    if role:
        ctx.load_cert_chain(root/role/"cert.pem",root/role/"key.pem")
    with urllib.request.urlopen("https://"+api+path,body,context=ctx,timeout=3) as r:
        return r.read()
def start(args,**kw):
    processes.append(sp.Popen(args,env={**env,**kw},stderr=sp.DEVNULL))
def wait(f):
    for _ in range(150):
        try:
            if f():
                return
        except OSError:
            pass
        time.sleep(.2)
    raise TimeoutError(str(f))
print("bash scripts/private-db.sh python3 -u scripts/secure-smoke.py",sp.check_output(["git","rev-parse","HEAD"],text=True).strip())
with tempfile.TemporaryDirectory() as tmp:
    root=pathlib.Path(tmp)
    binary=root/"scheduler-bin"
    sp.run(["go","build","-o",binary,"."],check=True)
    openssl("req","-new","-x509","-nodes","-newkey","rsa:2048","-days","1","-subj","/CN=lab","-keyout","key","-out","ca.pem")
    for name in ["api","scheduler","worker","tenant:red","tenant:blue","monitor"]:
        cert(name)
    client,peer,api,worker="http://"+port(),"http://"+port(),port(),port()
    env=dict(os.environ,ETCD_ENDPOINTS=client,DATABASE_URL_FILE=str(root/"secret"))
    (root/"secret").write_text(env.pop("DATABASE_URL"))
    env.pop("TEST_DATABASE_URL",None)
    sp.run([binary,"migrate"],env=env,check=True)
    processes=[]
    try:
        start(["python3","scripts/etcd-member.py",str(root/"data"),client,peer])
        wait(lambda:urllib.request.urlopen(client+"/health",timeout=1).status==200)
        for role,settings in [("api",dict(LISTEN=api)),("worker",dict(LISTEN=worker,ADVERTISE=worker)),("scheduler",{})]:
            start([binary,role],SCHEDULER_TLS_DIR=str(root/role),**settings)
        wait(lambda:request("monitor","/metrics"))
        try:
            request(None,"/metrics")
            raise AssertionError("no certificate accepted")
        except (ssl.SSLError,urllib.error.URLError,ConnectionResetError):
            print("missing client certificate rejected")
        jid=json.loads(request("tenant:red","/jobs",b'{"tenant":"red","payload":{"text":"verified"}}'))["id"]
        path="/jobs/"+jid
        wait(lambda:json.loads(request("tenant:red",path))["runs"][0]["state"]=="done")
        assert json.loads(request("tenant:red",path))["runs"][0]["result"]=="verified"
        print("authenticated submission and mTLS dispatch completed",jid)
        try:
            request("tenant:blue",path)
            raise AssertionError("cross-tenant read")
        except urllib.error.HTTPError as e:
            assert e.code==404
            print("cross-tenant read",e.code)
    finally:
        for p in reversed(processes):
            if p.poll() is None:
                p.terminate()
            p.wait()
print("PASS mTLS")
