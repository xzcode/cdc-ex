"""Run against the exact packaged application and isolated real services."""
import base64,hashlib,json,os,pathlib,secrets,socket,subprocess,time,urllib.request,urllib.error,select,socketserver,threading
e=os.environ
root=pathlib.Path(e["CONTROL_TEST_WORK"])
kind=e["CDC_TEST_CONTROL_TYPE"]
secret=e["CONTROL_TEST_SECRET"]
key=base64.b64encode(secrets.token_bytes(32)).decode()
token=secrets.token_hex(32)
count=int(e["CONTROL_TEST_COUNT"])
state=root/"state"
def port():
    with socket.socket() as s:
        s.bind(("127.0.0.1",0));return s.getsockname()[1]
p=port()
env=dict(e,CDC_MODE="server",CDC_DATA_DIR=str(state),CDC_PORT=str(p),CDC_ADMIN_TOKEN=token,CDC_MASTER_KEY=key,
         CDC_CONTROL_DB_TYPE=kind,CDC_CONTROL_ALLOW_INSECURE="true",
         CDC_CONTROL_MYSQL_HOST="127.0.0.1",CDC_CONTROL_MYSQL_PORT=e["CONTROL_TEST_SQL_PORT"],
         CDC_CONTROL_MYSQL_DATABASE="cdc_control",CDC_CONTROL_MYSQL_USER="root",CDC_CONTROL_MYSQL_PASSWORD=secret,CDC_CONTROL_MYSQL_SSL_MODE="REQUIRED",
         CDC_CONTROL_MONGO_DATABASE="cdc_control",CDC_CONTROL_MONGO_TLS="false")
env.pop("CDC_MASTER_KEY_FILE",None)
if e.get("CDC_TEST_OPERATIONS")=="true":env["CDC_MONITOR_INTERVAL_SECONDS"]="5"
if "CONTROL_TEST_MONGO_PORT" in e: env["CDC_CONTROL_MONGO_URI"]=f'mongodb://root:{secret}@127.0.0.1:{e["CONTROL_TEST_MONGO_PORT"]}/?authSource=admin&directConnection=true'
proc=None
def request(path,method="GET",body=None):
    data=json.dumps(body).encode() if body is not None else None
    req=urllib.request.Request(f"http://127.0.0.1:{p}/api"+path,data=data,method=method,headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
    with urllib.request.urlopen(req,timeout=30) as r:
        raw=r.read(); assert secret.encode() not in raw and token.encode() not in raw and key.encode() not in raw
        return json.loads(raw) if raw else None
def wait(check,timeout=100):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            if check():return
        except (urllib.error.URLError,TimeoutError,ConnectionError):pass
        if proc and proc.poll() is not None:raise AssertionError("Server exited")
        time.sleep(.5)
    raise AssertionError("Condition timed out")
def launch(overrides=None,name="server"):
    config=dict(env,**(overrides or {}))
    with (root/(name+".log")).open("ab") as log:
        return subprocess.Popen(["java","-Xmx640m","-XX:MaxDirectMemorySize=96m","-jar",e["CONTROL_TEST_JAR"]],env=config,stdout=log,stderr=subprocess.STDOUT)
def start():
    global proc
    proc=launch();wait(lambda:request("/health")["status"]=="UP")
def stop(kill=False):
    global proc
    if proc:
        if proc.poll() is None:
            proc.kill() if kill else proc.terminate()
            try:proc.wait(timeout=60)
            except subprocess.TimeoutExpired:proc.kill();proc.wait();raise
        proc=None
def reject(overrides,name):
    test=launch(dict(overrides,CDC_PORT=str(port())),name)
    try:assert test.wait(timeout=35)!=0,"Unexpected unsafe startup"
    finally:
        if test.poll() is None:test.kill();test.wait()
def sql(query):
    return subprocess.check_output(["docker","exec","-e","MYSQL_PWD="+secret,e["CONTROL_TEST_SQL_CONTAINER"],"mysql","-h127.0.0.1","-uroot","-NB","-e",query],text=True).strip()
def connection(id,db,table,repl):
    return {"id":id,"name":id,"endpoint":{"type":"MYSQL","options":{"host":"127.0.0.1","port":e["CONTROL_TEST_SQL_PORT"],"database":db,"table":table,"user":"root","password":secret,"sslMode":"REQUIRED","replicationServerId":str(repl)}}}
def status(i):
    return request(f"/tasks/task-{i}")["state"]
def started(i):
    return status(i) in ("CAPTURING","RETRYING")
try:
    start()
    for i in range(1,count+1):
        a=connection(f"source-{i}","src","items",55000+i)
        b=connection(f"target-{i}","dst",f"items_{i}",55000+i)
        request("/connections","POST",a);request("/connections","POST",b)
        # Preserve saved credentials across update without returning plaintext.
        a["name"]="Updated "+a["name"];a["endpoint"]["options"]["password"]=""
        request(f"/connections/source-{i}","PUT",a)
        request("/tasks","POST",{"id":f"task-{i}","name":f"Task {i}","sourceConnectionId":f"source-{i}","sinkConnectionId":f"target-{i}","snapshotMode":"initial","mapping":{"rename":{},"conversions":{},"exclude":[]}})
        request(f"/tasks/task-{i}/start","POST")
        wait(lambda:sql(f"SELECT COUNT(*) FROM dst.items_{i}")== "1")
    assert all(started(i) for i in range(1,count+1)),"Active task count regression"
    sql("UPDATE src.items SET name='streamed' WHERE id=1")
    wait(lambda:all(sql(f"SELECT name FROM dst.items_{i} WHERE id=1")=="streamed" for i in range(1,count+1)))
    assert len(request("/connections"))==2*count and len(request("/tasks"))==count and request("/audit")
    if kind=="MYSQL":
        assert sql("SELECT COUNT(*) FROM cdc_control.cdc_ex_records")==str(3*count)
        assert sql("SELECT COUNT(*) FROM cdc_control.cdc_ex_records WHERE LOCATE(UNHEX('"+secret.encode().hex()+"'),body)>0")=="0"
    elif kind=="MONGODB":
        output=subprocess.check_output(["docker","exec",e["CONTROL_TEST_MONGO_CONTAINER"],"mongosh","--quiet","-u","root","-p",secret,"--authenticationDatabase","admin","--eval","const d=db.getSiblingDB('cdc_control'); print(d.cdc_ex_records.countDocuments()); print(d.cdc_ex_records.findOne({kind:'connection'}).body._bsontype)"],text=True)
        assert output.strip().splitlines()==[str(3*count),"Binary"],"Unexpected stored MongoDB records"
    # Hard crash, not a graceful stop; recover metadata and local checkpoints.
    stop(kill=True)
    reject({"CDC_MASTER_KEY":base64.b64encode(secrets.token_bytes(32)).decode()},"wrong-key")
    if kind!="SQLITE":
        reject({"CDC_DATA_DIR":str(root/"other")},"wrong-owner")
        reject({"CDC_CONTROL_DB_TYPE":"SQLITE"},"wrong-backend")
        reject({"CDC_CONTROL_MYSQL_DATABASE":"cdc_empty","CDC_CONTROL_MONGO_DATABASE":"cdc_empty"},"missing-owner")
        assert not (state/"control.db").exists()
    else:
        reject({"CDC_CONTROL_DB_TYPE":"MYSQL"},"wrong-backend")
    sql("INSERT INTO src.items VALUES(2,'offline')")
    start()
    for i in range(1,count+1):
        assert status(i)=="STOPPED"
        request(f"/tasks/task-{i}/start","POST")
    wait(lambda:all(sql(f"SELECT COUNT(*) FROM dst.items_{i}")== "2" for i in range(1,count+1)))
    assert all(started(i) for i in range(1,count+1))
    for i in range(1,count+1):request(f"/tasks/task-{i}/pause","POST")
    def paused_all():
        states=[status(i) for i in range(1,count+1)]
        assert not any(s=="BLOCKED" for s in states), "Graceful pause unexpectedly blocked: "+str(states)
        return all(s=="PAUSED" for s in states)
    wait(paused_all)
    # Verify the stopped generation is actually resumable after the native close.
    sql("INSERT INTO src.items VALUES(3,'after-pause')")
    for i in range(1,count+1):request(f"/tasks/task-{i}/start","POST")
    wait(lambda:all(sql(f"SELECT COUNT(*) FROM dst.items_{i}")== "3" for i in range(1,count+1)))
    for i in range(1,count+1):request(f"/tasks/task-{i}/pause","POST")
    wait(paused_all)
    assert request("/audit")
    for i in range(1,count+1):assert (state/"tasks"/f"task-{i}"/"journal.db").exists()
    if e.get("CDC_TEST_TASK_BATCH")=="true":
        assert kind=="SQLITE"
        source_discovery=request("/connections/source-1/resources?query=batch_")
        assert source_discovery=={"resources":["batch_a","batch_b"],"truncated":False}
        assert request("/connections/target-1/resources?query=batch_&limit=1")=={"resources":["batch_a"],"truncated":True}
        # Traverse the namespace in pages smaller than its catalog.
        page=request("/connections/source-1/resources/page?query=batch_&limit=1")
        assert page=={"resources":["batch_a"],"nextAfter":"batch_a"}
        page=request("/connections/source-1/resources/page?query=batch_&limit=1&after=batch_a")
        assert page=={"resources":["batch_b"],"nextAfter":None}
        assert request("/connections/source-1/resources/page?query=batch_&limit=1&after=batch_b")=={"resources":[],"nextAfter":None}
        # More than the previous default response limit, with empty real InnoDB tables.
        sql("CREATE DATABASE catalog")
        for start_at in range(0,521,100):
            sql(";".join("CREATE TABLE catalog.t%04d(id BIGINT PRIMARY KEY)"%i for i in range(start_at,min(start_at+100,521))))
        request("/connections","POST",connection("catalog","catalog","t0000",56090))
        found=[];after=""
        while True:
            page=request("/connections/catalog/resources/page?limit=100&after="+after)
            found.extend(page["resources"])
            if page["nextAfter"] is None:break
            after=page["nextAfter"]
        assert found==["t%04d"%i for i in range(521)]
        print("Catalog: 521 real MySQL tables enumerated without the previous 500-item response boundary.")
        definitions=[{"id":"batch-"+str(i),"name":"Batch "+str(i),"group":"Orders",
                      "sourceConnectionId":"source-1","sinkConnectionId":"target-1","snapshotMode":"initial",
                      "sourceOverrides":{"table":name,"replicationServerId":str(56000+i)},
                      "sinkOverrides":{"table":name}} for i,name in enumerate(["batch_a","batch_b"],1)]
        # Whole structural validation before writes; no credential/host override or duplicated source IDs.
        def rejected(body):
            try:request("/tasks/batch","POST",{"tasks":body})
            except urllib.error.HTTPError as exc:assert exc.code in (400,409)
            else:raise AssertionError("Invalid batch accepted")
        bad=json.loads(json.dumps(definitions));bad[1]["sourceOverrides"]["password"]="override-forbidden";rejected(bad)
        bad=json.loads(json.dumps(definitions));bad[1]["sourceOverrides"]["replicationServerId"]=bad[0]["sourceOverrides"]["replicationServerId"];rejected(bad)
        assert len(request("/tasks"))==1
        created=request("/tasks/batch","POST",{"tasks":definitions})
        assert [r["outcome"] for r in created]==["CREATED","CREATED"]
        assert [r["outcome"] for r in request("/tasks/batch","POST",{"tasks":definitions})]==["UNCHANGED","UNCHANGED"]
        ids=[d["id"] for d in definitions]
        def bulk(action,group=None):
            return request("/tasks/bulk","POST",{"ids":ids,"action":action,"group":group})
        def batch_tasks():
            return [request("/tasks/"+i) for i in ids]
        draft=request("/tasks/batch-1")
        assert draft["definitionEditable"] is True
        revision=draft["definitionRevision"]
        def expect_conflict(path,method,body):
            try:request(path,method,body)
            except urllib.error.HTTPError as exc:assert exc.code in (400,409)
            else:raise AssertionError("Unsafe task update accepted")
        edited=dict(definitions[0],name="Edited draft")
        request("/tasks/batch-1/definition","PUT",{"definition":edited,"revision":revision})
        expect_conflict("/tasks/batch-1/metadata","PUT",{"name":"Stale","group":"Orders","revision":revision})
        assert request("/tasks/batch-1")["name"]=="Edited draft"
        assert all(r["outcome"]=="REQUESTED" for r in bulk("start"))
        wait(lambda:all(sql("SELECT COUNT(*) FROM dst."+name)=="1" for name in ["batch_a","batch_b"]))
        wait(lambda:all(t["state"]=="CAPTURING" for t in batch_tasks()))
        # Let the first health samples initialize; then deliver real streaming changes.
        wait(lambda:all(t["health"].get("capturedPerSecond") is not None for t in batch_tasks()))
        sql("INSERT INTO src.batch_a VALUES(2,'stream-a'); INSERT INTO src.batch_b VALUES(2,'stream-b')")
        wait(lambda:all(sql("SELECT COUNT(*) FROM dst."+name)=="2" for name in ["batch_a","batch_b"]))
        wait(lambda:all(t["health"].get("lastDeliveryDelayMillis") is not None for t in batch_tasks()))
        # Group updates while running do not change the resolved generation or offsets.
        assert all(r["outcome"]=="UPDATED" for r in bulk("group","Billing"))
        assert all(t["group"]=="Billing" and t["state"]=="CAPTURING" for t in batch_tasks())
        running=request("/tasks/batch-1")
        assert running["definitionEditable"] is False
        expect_conflict("/tasks/batch-1/definition","PUT",{"definition":edited,"revision":running["definitionRevision"]})
        renamed=request("/tasks/batch-1/metadata","PUT",{"name":"Running renamed","group":"Billing","revision":running["definitionRevision"]})
        assert renamed["name"]=="Running renamed" and renamed["state"]=="CAPTURING"
        copy=dict(edited,id="copied-task",name="Copied task",group="Copied",sourceOverrides={"table":"batch_a","replicationServerId":"56099"},sinkOverrides={"table":"items_1"})
        invalid=dict(copy,sinkOverrides={"table":"batch_a"})
        expect_conflict("/tasks/batch-1/copy","POST",{"definition":invalid,"revision":renamed["definitionRevision"]})
        copied=request("/tasks/batch-1/copy","POST",{"definition":copy,"revision":renamed["definitionRevision"]})
        assert copied["state"]=="DRAFT" and copied["definitionEditable"] and not (state/"tasks"/"copied-task").exists()
        assert request("/tasks/batch-1")["state"]=="CAPTURING"
        assert all(r["outcome"]=="REQUESTED" for r in bulk("pause"))
        wait(lambda:all(t["state"]=="PAUSED" for t in batch_tasks()))
        stop();start()
        assert all(t["group"]=="Billing" and t["health"]["journal"]["total"]>=2 for t in batch_tasks())
        sql("INSERT INTO src.batch_a VALUES(3,'resume-a'); INSERT INTO src.batch_b VALUES(3,'resume-b')")
        assert all(r["outcome"]=="REQUESTED" for r in bulk("start"))
        wait(lambda:all(sql("SELECT COUNT(*) FROM dst."+name)=="3" for name in ["batch_a","batch_b"]))
        assert all(r["outcome"]=="REQUESTED" for r in bulk("stop"))
        wait(lambda:all(t["state"]=="STOPPED" for t in batch_tasks()))
        print("Batch: real MySQL discovery, two independent tasks from shared connection templates, retry, group, bulk lifecycle, retained counters, live rates and event-age samples passed.")
    if e.get("CDC_TEST_OPERATIONS")=="true":
        assert kind=="SQLITE"
        class ProxyHandler(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    with socket.create_connection(("127.0.0.1",int(e["CONTROL_TEST_SQL_PORT"])),timeout=5) as upstream:
                        upstream.settimeout(None)
                        while True:
                            ready,_,_=select.select([self.request,upstream],[],[],30)
                            for channel in ready:
                                data=channel.recv(65536)
                                if not data:return
                                (upstream if channel is self.request else self.request).sendall(data)
                except OSError:pass
        class Proxy(socketserver.ThreadingTCPServer):
            allow_reuse_address=True
            daemon_threads=True
        proxy_port=port()
        proxy=None
        thread=None
        def online():
            global proxy,thread
            proxy=Proxy(("127.0.0.1",proxy_port),ProxyHandler)
            thread=threading.Thread(target=proxy.serve_forever,daemon=True)
            thread.start()
        def offline():
            global proxy,thread
            if proxy is not None:
                proxy.shutdown();proxy.server_close();thread.join(timeout=5);proxy=None;thread=None
        def op_task():return request("/tasks/ops-task")
        def recovery():return request("/tasks/ops-task/recovery")
        def alerts():return request("/operations/alerts?openOnly=false")["items"]
        def history():return request("/operations/history?taskId=ops-task&minutes=5")
        def scheduled():
            task=op_task()
            return task["state"]=="BLOCKED" and task["nextRetryAt"] is not None
        def delivered(i):
            return sql("SELECT COUNT(*) FROM dst.ops_items WHERE id="+str(i))=="1" and op_task()["state"]=="CAPTURING"
        try:
            sql("CREATE TABLE dst.ops_items LIKE src.items")
            online()
            request("/connections","POST",connection("ops-source","src","items",57111))
            dst=connection("ops-sink","dst","ops_items",57111);dst["endpoint"]["options"]["port"]=str(proxy_port)
            request("/connections","POST",dst)
            request("/tasks","POST",{"id":"ops-task","name":"Network recovery fixture","sourceConnectionId":"ops-source","sinkConnectionId":"ops-sink","snapshotMode":"initial","maxFailures":1})
            assert recovery()["policy"]["enabled"] is False
            policy={"enabled":True,"maxAttempts":2,"initialDelaySeconds":10}
            assert request("/tasks/ops-task/recovery","PUT",policy)["policy"]==policy
            request("/tasks/ops-task/start","POST")
            wait(lambda:delivered(3))
            wait(lambda:any(p["complete"] for p in history()["points"]))
            sql("INSERT INTO src.items VALUES(4,'ops-stream')")
            wait(lambda:delivered(4))
            wait(lambda:any((p["deliveredPerSecond"] or 0)>0 for p in history()["points"]))
            # Disconnect only the target's TCP endpoint. Native capture can continue.
            offline()
            sql("INSERT INTO src.items VALUES(5,'during-outage')")
            wait(scheduled,60)
            assert op_task()["health"]["journal"]["pending"]>=1
            alert=next(a for a in alerts() if a["taskId"]=="ops-task" and a["condition"]=="TASK_BLOCKED" and a["closedAt"] is None)
            request("/operations/alerts/"+str(alert["id"])+"/ack","POST")
            reviewed=next(a for a in alerts() if a["id"]==alert["id"])
            assert reviewed["acknowledgedAt"] is not None and reviewed["closedAt"] is None
            online()
            wait(lambda:delivered(5),90)
            assert recovery()["attemptsUsed"]==1
            wait(lambda:next(a for a in alerts() if a["id"]==alert["id"])["closedAt"] is not None)
            assert next(a for a in alerts() if a["id"]==alert["id"])["acknowledgedAt"]==reviewed["acknowledgedAt"]
            # Operator cancellation must win before the scheduled automatic start.
            offline();sql("INSERT INTO src.items VALUES(6,'cancelled-retry')")
            wait(scheduled,60)
            request("/tasks/ops-task/recovery/cancel","POST")
            assert recovery()["nextRetryAt"] is None
            online();request("/tasks/ops-task/start","POST");wait(lambda:delivered(6),90)
            # Pending automatic starts must not survive a service restart.
            offline();sql("INSERT INTO src.items VALUES(7,'restart-review')")
            wait(scheduled,60)
            old_points={p["at"] for p in history()["points"]}
            assert old_points
            stop(kill=True);online();start()
            assert recovery()["policy"]==policy and recovery()["nextRetryAt"] is None
            assert op_task()["state"]=="BLOCKED"
            assert old_points.issubset({p["at"] for p in history()["points"]})
            assert next(a for a in alerts() if a["id"]==alert["id"])["acknowledgedAt"]==reviewed["acknowledgedAt"]
            request("/tasks/ops-task/start","POST");wait(lambda:delivered(7),90)
            request("/tasks/ops-task/pause","POST");wait(lambda:op_task()["state"] in ("PAUSED","BLOCKED"))
            if op_task()["state"]=="BLOCKED":
                # Debezium can report a close failure after delivery on a loaded host.
                # Do not permit another worker to start in that process.
                assert op_task()["error"]=="STATE_CLOSE_FAILED" and op_task()["requiresServiceRestart"]
                assert recovery()["nextRetryAt"] is None
                try:request("/tasks/ops-task/start","POST")
                except urllib.error.HTTPError as exc:assert exc.code==409
                else:raise AssertionError("Unsafe cleanup-fenced restart accepted")
                stop();start()
                assert op_task()["state"]=="BLOCKED" and not op_task()["requiresServiceRestart"]
                print("Operations: native close failure correctly fenced until explicit process restart.")
            # A real schema fault must not be automatically restarted.
            sql("ALTER TABLE dst.ops_items ADD COLUMN extra INT NOT NULL DEFAULT 0")
            request("/tasks/ops-task/start","POST")
            wait(lambda:op_task()["state"]=="BLOCKED")
            assert recovery()["nextRetryAt"] is None
            assert any(a["taskId"]=="ops-task" and a["condition"]=="TASK_BLOCKED" and a["closedAt"] is None for a in alerts())
            print("Operations: real target network interruption, same-generation automatic restart, cancellation, explicit restart review, durable history, alert acknowledgement and schema-fault blocking passed.")
        finally:offline()
    if e.get("CDC_TEST_CONTROL_MIGRATION")=="true":
        assert kind=="SQLITE" and count==1
        def local_hashes():
            return {str(x.relative_to(state)):hashlib.sha256(x.read_bytes()).hexdigest()
                    for x in (state/"tasks").rglob("*") if x.is_file()}
        def metadata():
            return (request("/connections"),
                    [{k:v for k,v in t.items() if k!="health"} for t in request("/tasks")],
                    request("/audit"))
        def migrate_env(target,db):
            opts={"CDC_MODE":"migrate-control","CDC_MIGRATE_CONFIRM":"true","CDC_MIGRATE_DB_TYPE":target}
            for k,v in env.items():
                if k.startswith("CDC_CONTROL_") and k!="CDC_CONTROL_DB_TYPE":
                    opts["CDC_MIGRATE_"+k[len("CDC_CONTROL_"):]]=v
            if target=="MYSQL":opts["CDC_MIGRATE_MYSQL_DATABASE"]=db
            elif target=="MONGODB":opts["CDC_MIGRATE_MONGO_DATABASE"]=db
            return opts
        # Six directions with a new dedicated DB for each remote destination.
        # A live service must not be migrated, even when the task is paused.
        reject(migrate_env("MYSQL","migration_mysql_1"),"migration-live")
        sequence=[("MYSQL","migration_mysql_1"),("MONGODB","migration_mongo_2"),
                  ("SQLITE",""),("MONGODB","migration_mongo_4"),
                  ("MYSQL","migration_mysql_5"),("SQLITE","")]
        for n,(target,db) in enumerate(sequence,1):
            before=metadata()
            stop()
            hashes=local_hashes()
            binding=state/"control-store.binding"
            previous=binding.read_bytes() if binding.exists() else None
            opts=migrate_env(target,db)
            reject(dict(opts,CDC_MIGRATE_CONFIRM="false"),"migration-no-confirm")
            if n==5:
                # Attempt to overwrite the already used first MySQL repository.
                reject(migrate_env("MYSQL","migration_mysql_1"),"migration-occupied")
            assert (binding.read_bytes() if binding.exists() else None)==previous
            migration=launch(opts,"migration-"+str(n))
            try: assert migration.wait(timeout=90)==0,"Migration failed"
            finally:
                if migration.poll() is None:migration.kill();migration.wait()
            assert local_hashes()==hashes,"Migration changed local task state"
            assert binding.exists() and binding.read_text().splitlines()[0]==target
            reject({"CDC_CONTROL_DB_TYPE":env["CDC_CONTROL_DB_TYPE"]},"migration-old-backend")
            env["CDC_CONTROL_DB_TYPE"]=target
            if target=="MYSQL":env["CDC_CONTROL_MYSQL_DATABASE"]=db
            elif target=="MONGODB":env["CDC_CONTROL_MONGO_DATABASE"]=db
            start()
            assert metadata()==before,"Metadata changed during migration"
            assert status(1)=="PAUSED"
            sql(f"INSERT INTO src.items VALUES({3+n},'after-migration')")
            request("/tasks/task-1/start","POST")
            wait(lambda:sql("SELECT COUNT(*) FROM dst.items_1")==str(3+n))
            assert sql("SELECT name FROM dst.items_1 WHERE id="+str(3+n))=="after-migration"
            request("/tasks/task-1/pause","POST")
            wait(paused_all)
        assert sql("SELECT COUNT(*) FROM migration_mysql_1.cdc_ex_records")=="3"
        assert sql("SELECT COUNT(*) FROM migration_mysql_5.cdc_ex_records")=="3"
        print("All six offline migration directions: exact metadata, unchanged local journal/checkpoints, resumed real CDC; live/occupied/no-confirm/old-backend rejection passed.")
    print(f"{kind}: real metadata CRUD, credential preservation, owner/key checks, {count} simultaneous CDC tasks, crash and resume passed.")
finally:
    stop()
