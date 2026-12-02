"""Real SQL source/target schema preparation, guarded creation, and native CDC acceptance."""
import base64,json,os,pathlib,secrets,socket,subprocess,sys,tempfile,time,urllib.request,urllib.error
jar=sys.argv[1]
source=os.environ.get("CDC_TEST_SOURCE_TYPE") or "MYSQL"
target=os.environ.get("CDC_TEST_TARGET_TYPE") or source
assert (source in ("MYSQL","MARIADB") and target in ("MYSQL","MARIADB")) or source==target=="POSTGRESQL"
pg=source=="POSTGRESQL"
containers=[]
password=secrets.token_hex(24);token=secrets.token_hex(32);master=base64.b64encode(secrets.token_bytes(32)).decode()
def run(*args):
    return subprocess.check_output(args,stderr=subprocess.DEVNULL,text=True).strip()
def wait(check,timeout=100):
    until=time.monotonic()+timeout
    while time.monotonic()<until:
        try:
            if check():return
        except (urllib.error.URLError,ConnectionError,TimeoutError,subprocess.CalledProcessError):pass
        time.sleep(.4)
    raise AssertionError("Condition timed out")
def db(kind,server_id):
    name="ex-cdc-structure-"+secrets.token_hex(6)
    containers.append(name)
    args=["docker","run","-d","--name",name,"--memory=512m","--cpus=1","-p","127.0.0.1::"+("5432" if kind=="POSTGRESQL" else "3306")]
    if kind=="POSTGRESQL":
        args+=["-e","POSTGRES_PASSWORD="+password,"postgres:17.7","-c","shared_buffers=32MB","-c","wal_level=logical","-c","max_replication_slots=10","-c","max_wal_senders=10"]
    else:
        maria=kind=="MARIADB"
        prefix="MARIADB" if maria else "MYSQL"
        args+=["-e",prefix+"_ROOT_PASSWORD="+password,"-e",prefix+"_ROOT_HOST=%","mariadb:11.4.13" if maria else "mysql:8.4.13","--innodb-buffer-pool-size=64M","--max-connections=48","--server-id="+str(server_id),"--log-bin=cdc-bin","--binlog-format=ROW","--binlog-row-image=FULL"]
        args+=["--log-bin-compress=OFF","--binlog-legacy-event-pos=ON"] if maria else ["--performance-schema=OFF"]
    run(*args)
    port=run("docker","port",name,("5432" if kind=="POSTGRESQL" else "3306")+"/tcp").splitlines()[0].rsplit(":",1)[1]
    def sql(query):
        if kind=="POSTGRESQL":return run("docker","exec","-e","PGPASSWORD="+password,name,"psql","-h127.0.0.1","-U","postgres","-d","postgres","-XAtq","-v","ON_ERROR_STOP=1","-c",query)
        return run("docker","exec","-e","MYSQL_PWD="+password,name,"mariadb" if kind=="MARIADB" else "mysql","-h127.0.0.1","-uroot","-NB","-e",query)
    wait(lambda:sql("SELECT 1")=="1",120)
    return port,sql
with tempfile.TemporaryDirectory(prefix="ex-cdc-structure-") as directory:
    root=pathlib.Path(directory);proc=None
    try:
        sport,s= db(source,1)
        tport,t= (sport,s) if source==target else db(target,2)
        if pg:
            s("CREATE SCHEMA src; CREATE SCHEMA dst; CREATE TABLE src.items(id BIGINT PRIMARY KEY,name VARCHAR(40) NOT NULL,amount NUMERIC(18,2),ignored TEXT); ALTER TABLE src.items REPLICA IDENTITY FULL; CREATE PUBLICATION structure_pub FOR TABLE src.items;")
            s("SELECT pg_create_logical_replication_slot('structure_slot','pgoutput')")
        else:
            s("CREATE DATABASE src; CREATE TABLE src.items(id BIGINT PRIMARY KEY,name VARCHAR(40) NOT NULL,amount DECIMAL(18,2),ignored TEXT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci;")
            t("CREATE DATABASE dst")
        s("INSERT INTO src.items VALUES(1,'snapshot',12.34,'excluded')")
        t("CREATE TABLE dst.different(id BIGINT PRIMARY KEY,extra VARCHAR(10)); INSERT INTO dst.different VALUES(99,'keep')")
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0));port=sock.getsockname()[1]
        env=dict(os.environ,CDC_MODE="server",CDC_DATA_DIR=str(root/"state"),CDC_PORT=str(port),CDC_BIND="127.0.0.1",CDC_ADMIN_TOKEN=token,CDC_MASTER_KEY=master,CDC_CONTROL_DB_TYPE="SQLITE")
        env.pop("CDC_MASTER_KEY_FILE",None)
        for key in list(env):
            if key.startswith("CDC_ALERT_"):env.pop(key,None)
        def start():
            global proc
            with (root/"server.log").open("ab") as log:
                proc=subprocess.Popen(["java","-Xmx640m","-XX:MaxDirectMemorySize=96m","-jar",jar],env=env,stdout=log,stderr=subprocess.STDOUT)
            wait(lambda:req("/health")["status"]=="UP")
        def stop(kill=False):
            global proc
            if proc and proc.poll() is None:
                proc.kill() if kill else proc.terminate()
                try:proc.wait(timeout=60)
                except subprocess.TimeoutExpired:proc.kill();proc.wait();raise
            proc=None
        def req(path,method="GET",body=None):
            if proc is not None and proc.poll() is not None:raise AssertionError("Server exited")
            r=urllib.request.Request("http://127.0.0.1:"+str(port)+"/api"+path,data=None if body is None else json.dumps(body).encode(),method=method,headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
            with urllib.request.urlopen(r,timeout=35) as resp:
                data=resp.read()
                assert all(v.encode() not in data for v in (password,token,master))
                return json.loads(data) if data else None
        def rejected(path,body):
            try:req(path,"POST",body)
            except urllib.error.HTTPError as exc:assert exc.code in (400,409)
            else:raise AssertionError("Unsafe DDL request accepted")
        def connection(id,kind,port,namespace,table):
            options=dict(host="127.0.0.1",port=port,user="postgres" if pg else "root",password=password,database="postgres" if pg else namespace,table=table,sslMode="disable" if pg else "REQUIRED")
            if pg:options.update(schema=namespace,slot="structure_slot",publication="structure_pub",allowInsecure="true")
            else:options.update(replicationServerId="58701")
            return dict(id=id,name=id,endpoint=dict(type=kind,options=options))
        def task(id,dest,**extra):
            return req("/tasks","POST",dict(id=id,name=id,sourceConnectionId="source",sinkConnectionId=dest,snapshotMode="initial",mapping={"rename":{"name":"title"},"exclude":["ignored"],"conversions":{}},**extra))
        def plan(id):return req("/tasks/"+id+"/structure")
        def apply(id,p,confirm=True):return req("/tasks/"+id+"/structure/create","POST",dict(revision=p["revision"],confirm=confirm))
        def exists(table):
            return t("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='dst' AND table_name='"+table+"'")=="1"
        start()
        req("/connections","POST",connection("source",source,sport,"src","items"))
        req("/connections","POST",connection("target",target,tport,"dst","prepared"))
        req("/connections","POST",connection("different",target,tport,"dst","different"))
        req("/connections","POST",connection("race",target,tport,"dst","race"))
        task("prepare","target");task("difference","different");task("race","race")
        p=plan("prepare");assert p["status"]=="MISSING" and p["canCreate"] and not exists("prepared")
        assert [c["name"] for c in p["desired"]["columns"]]==["id","title","amount"]
        assert p["desired"]["keys"]==["id"] and "CREATE TABLE" in p["sql"] and "DROP TABLE" not in p["sql"]
        assert not p["desired"]["columns"][1]["nullable"]
        rejected("/tasks/prepare/structure/create",dict(revision=p["revision"],confirm=False))
        assert not exists("prepared")
        s("ALTER TABLE src.items ADD COLUMN optional_value INTEGER")
        rejected("/tasks/prepare/structure/create",dict(revision=p["revision"],confirm=True))
        assert not exists("prepared")
        p=plan("prepare");assert p["status"]=="MISSING" and "optional_value" in p["sql"]
        diff=plan("difference");assert diff["status"]=="DIFFERENT" and not diff["canCreate"] and diff["differences"]
        rejected("/tasks/difference/structure/create",dict(revision=diff["revision"],confirm=True))
        assert t("SELECT extra FROM dst.different WHERE id=99")=="keep"
        race=plan("race");assert race["canCreate"]
        t("CREATE TABLE dst.race(id BIGINT PRIMARY KEY); INSERT INTO dst.race VALUES(42)")
        rejected("/tasks/race/structure/create",dict(revision=race["revision"],confirm=True))
        assert t("SELECT id FROM dst.race")=="42"
        created=apply("prepare",p)
        assert created["status"]=="MATCHED" and not created["canCreate"] and created["desired"]==created["actual"]
        assert exists("prepared") and t("SELECT COUNT(*) FROM dst.prepared")=="0"
        assert req("/tasks/prepare")["state"]=="DRAFT" and not (root/"state"/"tasks"/"prepare").exists()
        rejected("/tasks/prepare/structure/create",dict(revision=p["revision"],confirm=True))
        assert any(a["action"]=="CREATE_TARGET_TABLE" and a["resource"]=="prepare" and a["result"]=="CREATED" for a in req("/audit"))
        req("/tasks/prepare/validate","POST");req("/tasks/prepare/start","POST")
        wait(lambda:t("SELECT title FROM dst.prepared WHERE id=1")=="snapshot")
        s("INSERT INTO src.items VALUES(2,'stream',56.78,'excluded',9)")
        wait(lambda:t("SELECT title FROM dst.prepared WHERE id=2")=="stream")
        wait(lambda:req("/tasks/prepare")["health"]["journal"]["pending"]==0)
        assert t("SELECT amount FROM dst.prepared WHERE id=2")=="56.78"
        assert not plan("prepare")["canCreate"]
        stop(kill=True);start()
        assert req("/tasks/prepare")["state"]=="STOPPED"
        req("/tasks/prepare/start","POST");s("UPDATE src.items SET name='resumed' WHERE id=2")
        wait(lambda:t("SELECT title FROM dst.prepared WHERE id=2")=="resumed")
        assert t("SELECT COUNT(*) FROM dst.prepared")=="2"
        print(source+" -> "+target+": reviewed missing table creation, mapping/nullability/types, stale and concurrent plan rejection, unchanged existing tables, native snapshot/stream and hard restart recovery passed.")
    except Exception:
        if (root/"server.log").exists():
            log=(root/"server.log").read_text(errors="replace")
            for secret in (password,token,master):log=log.replace(secret,"[redacted]")
            print("\n".join(log.splitlines()[-35:]))
        raise
    finally:
        if proc and proc.poll() is None:
            proc.terminate()
            try:proc.wait(timeout=60)
            except subprocess.TimeoutExpired:proc.kill();proc.wait()
        for container in containers:subprocess.run(["docker","rm","-fv",container],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
