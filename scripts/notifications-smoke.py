"""Packaged server, isolated verified-TLS webhook and SMTP protocol fixtures. No external delivery."""
import email, email.policy, hashlib, hmac, http.server, json, os, pathlib, secrets, socket, socketserver, ssl, subprocess, sys, tempfile, threading, time, urllib.request
jar=sys.argv[1]
with tempfile.TemporaryDirectory(prefix="ex-cdc-notify-") as d:
    root=pathlib.Path(d)
    cert=root/"cert.pem"; private=root/"key.pem"; trust=root/"trust.p12"
    subprocess.run(["openssl","req","-x509","-newkey","rsa:2048","-nodes","-days","1","-subj","/CN=localhost","-addext","subjectAltName=DNS:localhost,IP:127.0.0.1","-keyout",str(private),"-out",str(cert)],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    subprocess.run(["keytool","-importcert","-noprompt","-alias","fixture","-file",str(cert),"-keystore",str(trust),"-storetype","PKCS12","-storepass","changeit"],check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    tls=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER);tls.load_cert_chain(cert,private)
    secret=secrets.token_hex(32);bearer=secrets.token_hex(24);token=secrets.token_hex(32);master=__import__("base64").b64encode(secrets.token_bytes(32)).decode()
    web=[];mail=[];errors=[]
    class Hook(http.server.BaseHTTPRequestHandler):
        def log_message(self,*args):pass
        def do_POST(self):
            try:
                assert self.path=="/alerts"
                body=self.rfile.read(int(self.headers["Content-Length"]))
                timestamp=self.headers["X-EX-CDC-Timestamp"]
                expected="sha256="+hmac.new(secret.encode(),timestamp.encode()+b"."+body,hashlib.sha256).hexdigest()
                assert hmac.compare_digest(expected,self.headers["X-EX-CDC-Signature"])
                assert self.headers["Authorization"]=="Bearer "+bearer
                event=json.loads(body)
                assert self.headers["Idempotency-Key"]==event["eventId"]
                assert set(event)=={"product","event","eventId","alertId","taskId","condition","code","openedAt"}
                assert event["product"]=="EX CDC" and event["event"]=="alert.opened"
                assert event["taskId"]=="fault-task" and event["condition"]=="TASK_BLOCKED"
                web.append(event)
                self.send_response(503 if len(web)==1 else 204);self.end_headers()
            except Exception as exc:
                errors.append(type(exc).__name__);self.send_response(400);self.end_headers()
    class MailHandler(socketserver.StreamRequestHandler):
        def handle(self):
            try:
                def send(line):self.wfile.write(line+b"\r\n");self.wfile.flush()
                send(b"220 localhost ESMTP")
                while True:
                    line=self.rfile.readline(65536)
                    if not line:return
                    verb=line.split(b" ",1)[0].strip().upper()
                    if verb in (b"EHLO",b"HELO"):send(b"250 localhost")
                    elif verb in (b"MAIL",b"RCPT",b"RSET",b"NOOP"):send(b"250 OK")
                    elif verb==b"DATA":
                        send(b"354 End data with <CRLF>.<CRLF>")
                        lines=[]
                        while True:
                            line=self.rfile.readline(65536)
                            if not line:raise EOFError()
                            if line==b".\r\n":break
                            lines.append(line[1:] if line.startswith(b"..") else line)
                            if sum(map(len,lines))>65536:raise ValueError("Message too large")
                        msg=email.message_from_bytes(b"".join(lines),policy=email.policy.default)
                        assert msg["From"].addresses[0].addr_spec=="alerts@example.invalid"
                        assert msg["To"].addresses[0].addr_spec=="ops@example.invalid"
                        assert "EX CDC" in str(msg["Subject"]) and "fault-task" in str(msg["Subject"])
                        assert "Task: fault-task" in msg.get_content()
                        mail.append(str(msg["Message-ID"]));send(b"250 Accepted")
                    elif verb==b"QUIT":send(b"221 Bye");return
                    else:send(b"500 Unsupported")
            except Exception as exc:errors.append(type(exc).__name__)
    class MailServer(socketserver.ThreadingTCPServer):
        allow_reuse_address=True
        daemon_threads=True
    hook=http.server.ThreadingHTTPServer(("127.0.0.1",0),Hook)
    hook.socket=tls.wrap_socket(hook.socket,server_side=True)
    smtp=MailServer(("127.0.0.1",0),MailHandler)
    smtp.socket=tls.wrap_socket(smtp.socket,server_side=True)
    for server in (hook,smtp):threading.Thread(target=server.serve_forever,daemon=True).start()
    with socket.socket() as s:
        s.bind(("127.0.0.1",0));port=s.getsockname()[1]
    # Hold a non-listening socket to reserve a definitely unavailable database endpoint.
    unavailable=socket.socket();unavailable.bind(("127.0.0.1",0));dbport=unavailable.getsockname()[1]
    env=dict(os.environ,CDC_MODE="server",CDC_DATA_DIR=str(root/"data"),CDC_PORT=str(port),CDC_BIND="127.0.0.1",CDC_ADMIN_TOKEN=token,CDC_MASTER_KEY=master,CDC_CONTROL_DB_TYPE="SQLITE",
        CDC_MONITOR_INTERVAL_SECONDS="5",CDC_ALERT_WEBHOOK_URL=f"https://127.0.0.1:{hook.server_port}/alerts",CDC_ALERT_WEBHOOK_SECRET=secret,CDC_ALERT_WEBHOOK_BEARER=bearer,
        CDC_ALERT_SMTP_HOST="127.0.0.1",CDC_ALERT_SMTP_PORT=str(smtp.server_address[1]),CDC_ALERT_SMTP_TLS="SSL",CDC_ALERT_SMTP_FROM="alerts@example.invalid",CDC_ALERT_SMTP_TO="ops@example.invalid",CDC_ALERT_SMTP_USER="",CDC_ALERT_SMTP_PASSWORD="",CDC_ALERT_MAX_ATTEMPTS="3")
    env.pop("CDC_MASTER_KEY_FILE",None)
    proc=None
    def req(path,method="GET",body=None):
        r=urllib.request.Request(f"http://127.0.0.1:{port}/api"+path,data=None if body is None else json.dumps(body).encode(),method=method,headers={"Authorization":"Bearer "+token,"Content-Type":"application/json"})
        with urllib.request.urlopen(r,timeout=20) as response:
            raw=response.read()
            assert all(value.encode() not in raw for value in (secret,bearer,token,master))
            return json.loads(raw) if raw else None
    def wait(check,timeout=65):
        end=time.monotonic()+timeout
        while time.monotonic()<end:
            try:
                if check():return
            except (urllib.error.URLError,ConnectionError,TimeoutError):pass
            if proc is not None and proc.poll() is not None:raise AssertionError("Server exited")
            time.sleep(.25)
        raise AssertionError("Condition timed out")
    def start():
        global proc
        with (root/"server.log").open("ab") as log:
            proc=subprocess.Popen(["java","-Xmx512m",f"-Djavax.net.ssl.trustStore={trust}","-Djavax.net.ssl.trustStorePassword=changeit","-jar",jar],env=env,stdout=log,stderr=subprocess.STDOUT)
        wait(lambda:req("/health")["status"]=="UP")
    def stop(kill=False):
        global proc
        if proc:
            if proc.poll() is None:
                proc.kill() if kill else proc.terminate()
                try:proc.wait(timeout=60)
                except subprocess.TimeoutExpired:proc.kill();proc.wait();raise
            proc=None
    try:
        start()
        assert req("/operations/notifications")["channels"]==["EMAIL","WEBHOOK"]
        for name,db in [("source","source_db"),("target","target_db")]:
            req("/connections","POST",{"id":name,"name":name,"endpoint":{"type":"MYSQL","options":{"host":"127.0.0.1","port":str(dbport),"database":db,"table":"items","user":"fixture","password":"fixture-only","sslMode":"REQUIRED","replicationServerId":"57701"}}})
        req("/tasks","POST",{"id":"fault-task","name":"Notification fixture","sourceConnectionId":"source","sinkConnectionId":"target","snapshotMode":"initial"})
        req("/tasks/fault-task/start","POST")
        wait(lambda:req("/tasks/fault-task")["state"]=="BLOCKED")
        def waiting_retry():
            status=req("/operations/notifications")
            return len(web)==1 and len(mail)==1 and status["counts"].get("PENDING")==1 and status["counts"].get("SENT")==1
        wait(waiting_retry)
        before=req("/operations/notifications")
        assert len(before["recent"])==2
        stop(kill=True);start()
        wait(lambda:req("/operations/notifications")["counts"].get("SENT")==2)
        after=req("/operations/notifications")
        assert len(web)==2 and web[0]==web[1] and len(mail)==1
        assert {n["eventId"] for n in before["recent"]}=={n["eventId"] for n in after["recent"]}
        assert sorted(n["attempts"] for n in after["recent"])==[1,2]
        assert not errors,errors
        alert=req("/operations/alerts")["items"][0]
        req("/operations/alerts/"+str(alert["id"])+"/ack","POST")
        time.sleep(6)
        assert len(web)==2 and len(mail)==1 and len(req("/operations/notifications")["recent"])==2
        stop();env["CDC_ALERT_WEBHOOK_URL"]="";env["CDC_ALERT_SMTP_HOST"]="";start()
        assert req("/operations/notifications")["workerStatus"]=="DISABLED"
        assert req("/operations/notifications")["counts"]["SENT"]==2
        print("Verified TLS SMTP accepted message, signed HTTPS webhook 503 retry with stable event ID after hard restart, durable delivery history, alert deduplication and disabled channels passed.")
    except Exception:
        if (root/"server.log").exists():
            log=(root/"server.log").read_text(errors="replace")
            for value in (secret,bearer,token,master):log=log.replace(value,"[redacted]")
            print("\n".join(log.splitlines()[-30:]))
        raise
    finally:
        stop();unavailable.close()
        for server in (hook,smtp):server.shutdown();server.server_close()
