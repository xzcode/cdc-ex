"""Real native multi-table capture. Disposable SQL service and target TCP proxy only."""
import copy,json,os,pathlib,secrets,select,socket,socketserver,sqlite3,subprocess,sys,tempfile,threading,time
jar=sys.argv[1]
kind=os.environ.get("CDC_TEST_SOURCE_TYPE") or "MYSQL"
assert kind in ("MYSQL","MARIADB")
maria=kind=="MARIADB"
password=secrets.token_hex(24)
container="ex-cdc-shared-"+secrets.token_hex(6)
proc=None;proxy=None;thread=None
def run(*args):return subprocess.check_output(args,stderr=subprocess.DEVNULL,text=True).strip()
def wait(check,timeout=100):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        try:
            if check():return
        except (subprocess.CalledProcessError,sqlite3.Error,OSError):pass
        if proc is not None and proc.poll() is not None:raise AssertionError("Shared runner exited")
        time.sleep(.4)
    raise AssertionError("Condition timed out")
def sql(query):
    return run("docker","exec","-e","MYSQL_PWD="+password,container,"mariadb" if maria else "mysql","-h127.0.0.1","-uroot","-NB","-e",query)
def capture_count():
    return sql("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE COMMAND LIKE 'Binlog Dump%'")
with tempfile.TemporaryDirectory(prefix="ex-cdc-shared-") as directory:
    root=pathlib.Path(directory);state=root/"state";groupfile=root/"group.json"
    try:
        prefix="MARIADB" if maria else "MYSQL"
        args=["docker","run","-d","--name",container,"--memory=768m","--cpus=1","-p","127.0.0.1::3306","-e",prefix+"_ROOT_PASSWORD="+password,"-e",prefix+"_ROOT_HOST=%","mariadb:11.4.13" if maria else "mysql:8.4.13","--innodb-buffer-pool-size=64M","--max-connections=64","--server-id=1","--log-bin=cdc-bin","--binlog-format=ROW","--binlog-row-image=FULL"]
        args+=["--log-bin-compress=OFF","--binlog-legacy-event-pos=ON"] if maria else ["--performance-schema=OFF"]
        run(*args)
        wait(lambda:sql("SELECT 1")=="1",120)
        port=run("docker","port",container,"3306/tcp").splitlines()[0].rsplit(":",1)[1]
        sql("CREATE DATABASE src; CREATE DATABASE dst; CREATE TABLE src.a(id BIGINT PRIMARY KEY,name VARCHAR(40)); CREATE TABLE src.b LIKE src.a; CREATE TABLE dst.a LIKE src.a; CREATE TABLE dst.b LIKE src.b; INSERT INTO src.a VALUES(1,'a-snapshot'); INSERT INTO src.b VALUES(1,'b-snapshot')")
        class Handler(socketserver.BaseRequestHandler):
            def handle(self):
                try:
                    with socket.create_connection(("127.0.0.1",int(port)),timeout=5) as upstream:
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
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0));proxy_port=sock.getsockname()[1]
        def online():
            global proxy,thread
            proxy=Proxy(("127.0.0.1",proxy_port),Handler)
            thread=threading.Thread(target=proxy.serve_forever,daemon=True);thread.start()
        def offline():
            global proxy,thread
            if proxy is not None:
                proxy.shutdown();proxy.server_close();thread.join(timeout=5);proxy=None;thread=None
        online()
        def task(table):
            options=dict(host="127.0.0.1",port=port,user="root",password=password,database="src",table=table,sslMode="REQUIRED",replicationServerId="59101")
            target=dict(options,database="dst",port=str(proxy_port) if table=="b" else port)
            return dict(id=table,source=dict(type=kind,options=options),sink=dict(type=kind,options=target),snapshotMode="initial",journalBytes=8388608,journalEvents=10000,batchSize=64,maxFailures=1)
        group=dict(id="shared-fixture",members=[task("a"),task("b")])
        def write_group(value):groupfile.write_text(json.dumps(value));groupfile.chmod(0o600)
        write_group(group)
        env=dict(os.environ,CDC_MODE="shared-capture",CDC_SHARED_GROUP_FILE=str(groupfile),CDC_DATA_DIR=str(state))
        def start():
            global proc
            with (root/"runner.log").open("ab") as log:
                proc=subprocess.Popen(["java","-Xmx640m","-XX:MaxDirectMemorySize=96m","-jar",jar],env=env,stdout=log,stderr=subprocess.STDOUT)
        def stop(kill=True):
            global proc
            if proc:
                if proc.poll() is None:
                    proc.kill() if kill else proc.terminate()
                    try:proc.wait(timeout=75)
                    except subprocess.TimeoutExpired:proc.kill();proc.wait();raise
                proc=None
        def rejected(name,config=None):
            path=root/(name+".log")
            if config is not None:write_group(config)
            try:
                with path.open("wb") as log:
                    result=subprocess.run(["java","-Xmx384m","-jar",jar],env=env,stdout=log,stderr=subprocess.STDOUT,timeout=35)
                assert result.returncode==2,"Unsafe shared group startup accepted: "+name
            finally:write_group(group)
        def stats(table):
            path=state/"members"/table/"journal.db"
            with sqlite3.connect("file:"+str(path)+"?mode=ro",uri=True,timeout=3) as connection:
                result=dict(connection.execute("SELECT k,v FROM metadata WHERE k IN ('event_count','consumed_count')").fetchall())
                return int(result["event_count"]),int(result["event_count"])-int(result["consumed_count"])
        def both(value,id):
            return sql("SELECT name FROM dst.a WHERE id="+str(id))==value+"-a" and sql("SELECT name FROM dst.b WHERE id="+str(id))==value+"-b"
        start()
        wait(lambda:sql("SELECT name FROM dst.a WHERE id=1")=="a-snapshot" and sql("SELECT name FROM dst.b WHERE id=1")=="b-snapshot")
        wait(lambda:capture_count()=="1")
        sql("START TRANSACTION; INSERT INTO src.a VALUES(2,'stream-a'); INSERT INTO src.b VALUES(2,'stream-b'); COMMIT")
        wait(lambda:both("stream",2))
        wait(lambda:stats("a")== (2,0) and stats("b")== (2,0))
        assert capture_count()=="1"
        rejected("live-owner")
        # A target outage blocks only its delivery lane; the other receives new source changes.
        offline()
        sql("START TRANSACTION; INSERT INTO src.b VALUES(3,'outage-b'); INSERT INTO src.a VALUES(3,'outage-a'); COMMIT")
        wait(lambda:sql("SELECT name FROM dst.a WHERE id=3")=="outage-a")
        wait(lambda:stats("b")[1]>=1 and "Shared member b blocked" in (root/"runner.log").read_text())
        assert sql("SELECT COUNT(*) FROM dst.b WHERE id=3")=="0"
        sql("START TRANSACTION; INSERT INTO src.a VALUES(4,'continued-a'); INSERT INTO src.b VALUES(4,'continued-b'); COMMIT")
        wait(lambda:sql("SELECT name FROM dst.a WHERE id=4")=="continued-a" and stats("b")[1]>=2)
        assert capture_count()=="1"
        stop(kill=True)
        # A server-side Binlog Dump thread can remain visible until socket failure
        # is observed or the same client ID reconnects. Count the new live stream
        # after it has resumed and delivered real events, not the idle dead peer.
        online()
        # Reject membership/config changes before source restart, and never recreate a missing journal.
        changed=copy.deepcopy(group);changed["members"][0]["mapping"]={"rename":{},"exclude":["name"],"conversions":{}}
        rejected("changed-generation",changed)
        member=state/"members"/"b";hidden=state/"members"/"b-retained"
        member.rename(hidden)
        try:rejected("missing-member")
        finally:hidden.rename(member)
        sql("START TRANSACTION; INSERT INTO src.a VALUES(5,'offline-a'); INSERT INTO src.b VALUES(5,'offline-b'); COMMIT")
        start()
        wait(lambda:both("outage",3) and both("continued",4) and both("offline",5))
        wait(lambda:stats("a")== (5,0) and stats("b")== (5,0))
        wait(lambda:capture_count()=="1")
        # Selected source schema changes must stop the shared stream, not skip a table.
        sql("ALTER TABLE src.b ADD COLUMN changed INTEGER")
        sql("INSERT INTO src.b VALUES(6,'must-not-deliver',1)")
        deadline=time.monotonic()+60
        while proc.poll() is None and time.monotonic()<deadline:time.sleep(.5)
        assert proc.poll()==2,"Shared source schema change did not block"
        proc=None
        assert sql("SELECT COUNT(*) FROM dst.b WHERE id=6")=="0"
        print(kind+": two-table shared native capture; exactly one observed Binlog Dump session, independent target failure/backlog, hard restart, exact five rows per lane, membership/owner fences and selected-schema blocking passed.")
    except Exception:
        if (root/"runner.log").exists():
            print("\n".join((root/"runner.log").read_text(errors="replace").replace(password,"[redacted]").splitlines()[-40:]))
        raise
    finally:
        if proc and proc.poll() is None:
            proc.kill();proc.wait()
        if proxy is not None:proxy.shutdown();proxy.server_close()
        subprocess.run(["docker","rm","-fv",container],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
