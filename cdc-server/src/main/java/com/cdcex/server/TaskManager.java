package com.cdcex.server;

import com.cdcex.core.*;
import com.cdcex.runtime.*;
import com.cdcex.storage.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public final class TaskManager implements AutoCloseable {
    private final ControlRepository store;private final ConnectorRegistry registry;private final Path directory;
    private final ExecutorService executor=Executors.newVirtualThreadPerTaskExecutor();
    private final Map<String,Worker> active=new ConcurrentHashMap<>();
    private final Map<String,TaskRuntime.Health> completed=new ConcurrentHashMap<>();
    private final AtomicBoolean closing=new AtomicBoolean();
    private final OperationsStore operations;
    private final ScheduledExecutorService maintenance=Executors.newScheduledThreadPool(2,Thread.ofPlatform().daemon().name("cdc-ops-",0).factory());
    private record Attempt(int used,long nextAt){}
    public record RecoveryStatus(OperationsStore.Policy policy,int attemptsUsed,Long nextRetryAt){}
    // Pending automatic starts are intentionally session-local: restart requires explicit operator review.
    private final Map<String,Attempt> attempts=new ConcurrentHashMap<>();
    private final Set<String> cleanupFences=ConcurrentHashMap.newKeySet();
    public TaskManager(ControlRepository store,ConnectorRegistry registry,Path directory,OperationsStore operations)throws Exception{
        this.store=store;this.registry=registry;this.directory=directory;this.operations=operations;store.recoverInterrupted();
        maintenance.scheduleWithFixedDelay(this::sampleOperations,1,operations.interval(),TimeUnit.SECONDS);
        maintenance.scheduleWithFixedDelay(this::retryDue,1,1,TimeUnit.SECONDS);
    }
    public synchronized RecoveryStatus recovery(String id)throws Exception{
        store.get("task",id);var p=operations.policy(id);var a=attempts.getOrDefault(id,new Attempt(0,0));
        return new RecoveryStatus(p,a.used(),a.nextAt()==0?null:a.nextAt());
    }
    public synchronized RecoveryStatus recovery(String id,OperationsStore.Policy policy)throws Exception{
        store.get("task",id);operations.policy(id,policy);
        var a=attempts.get(id);
        if(a!=null&&(!policy.enabled()||a.used()>=policy.maxAttempts()))attempts.put(id,new Attempt(a.used(),0));
        store.audit("RECOVERY_POLICY",id,policy.enabled()?"ENABLED":"DISABLED");
        return recovery(id);
    }
    public synchronized RecoveryStatus cancelRecovery(String id)throws Exception{
        store.get("task",id);cancelPending(id);return recovery(id);
    }
    private void cancelPending(String id){
        var a=attempts.get(id);if(a!=null&&a.nextAt()>0)attempts.put(id,new Attempt(a.used(),0));
    }
    private synchronized void sampleOperations(){
        if(closing.get())return;
        try{
            List<OperationsStore.Observation> observations=new ArrayList<>();
            for(var record:store.list("task")){
                Worker w=active.get(record.id());TaskRuntime.Health h=null;String state=record.state(),error=record.error(),epoch=null;
                if(w!=null&&w.runner!=null&&!w.stopping.get()){
                    try{
                        h=w.runner.runtime().health();state=h.state().name();error=h.errorCode();
                        if(Set.of("CAPTURING","RETRYING").contains(state))epoch=w.epoch;
                    }catch(Exception ignored){h=null;}
                }
                observations.add(new OperationsStore.Observation(record.id(),state,error,w!=null,epoch,h));
            }
            operations.sample(observations,System.currentTimeMillis(),System.nanoTime());
        }catch(Exception e){operations.collectionFailed();System.err.println("Operational sampling unavailable; CDC workers retain their independent journals");}
    }
    private synchronized void retryDue(){
        if(closing.get())return;
        long now=System.currentTimeMillis();
        for(var entry:List.copyOf(attempts.entrySet())){
            String id=entry.getKey();Attempt attempt=entry.getValue();
            if(attempt.nextAt()==0||attempt.nextAt()>now||active.containsKey(id))continue;
            try{
                var policy=operations.policy(id);
                if(!policy.enabled()||attempt.used()>=policy.maxAttempts()||!store.get("task",id).state().equals("BLOCKED")){
                    cancelPending(id);continue;
                }
                attempts.put(id,new Attempt(attempt.used()+1,0));
                startInternal(id,true);
            }catch(Exception e){
                cancelPending(id);
                System.err.println("Automatic recovery request failed for task "+id+"; manual review required");
            }
        }
    }
    private void scheduleRecovery(String id)throws Exception{
        var policy=operations.policy(id);var previous=attempts.getOrDefault(id,new Attempt(0,0));
        if(!policy.enabled()||previous.used()>=policy.maxAttempts())return;
        long seconds=Math.min(300L,(long)policy.initialDelaySeconds()*(1L<<previous.used()));
        attempts.put(id,new Attempt(previous.used(),System.currentTimeMillis()+seconds*1000L));
        try{store.audit("AUTO_RETRY_SCHEDULED",id,"REQUESTED");}catch(Exception ignored){}
    }
    Endpoint connection(String id)throws Exception{return CdcApplication.JSON.readValue(store.get("connection",id).json(),Endpoint.class);}
    TaskDefinition definition(String id)throws Exception{return CdcApplication.JSON.readValue(store.get("task",id).json(),TaskDefinition.class);}
    TaskSpec specification(String id)throws Exception{TaskDefinition d=definition(id);return d.resolve(connection(d.sourceConnectionId()),connection(d.sinkConnectionId()));}
    Path taskDirectory(String id){ControlStore.id(id);return directory.resolve("tasks").resolve(id);}
    record BatchResult(String id,String outcome,String code){}
    private static BatchResult failure(String id,Exception e){
        return new BatchResult(id,"FAILED",e instanceof NoSuchElementException?"NOT_FOUND":e instanceof IllegalArgumentException?"INVALID_CONFIGURATION":e instanceof IllegalStateException?"CONFLICT":Failure.describe(e).code());
    }
    private TaskSpec checkDefinition(TaskDefinition d)throws Exception{return checkDefinition(d,connection(d.sourceConnectionId()),connection(d.sinkConnectionId()));}
    private TaskSpec checkDefinition(TaskDefinition d,Endpoint source,Endpoint sink)throws Exception{
        TaskSpec spec=d.resolve(source,sink);
        if(d.sourceConnectionId().equals(d.sinkConnectionId())&&spec.source().equals(spec.sink()))throw new IllegalArgumentException("Source and destination must differ");
        var capabilities=registry.get(spec.source().type()).capabilities().get("sourceModes");
        if(!(capabilities instanceof List<?> modes)||!modes.contains(spec.snapshotMode()))throw new IllegalArgumentException("Unsupported capture mode");
        registry.get(spec.sink().type());
        return spec;
    }
    public synchronized void create(TaskDefinition d)throws Exception{
        checkDefinition(d);
        if(Files.exists(taskDirectory(d.id()),LinkOption.NOFOLLOW_LINKS))throw new IllegalStateException("Task recovery directory already exists");
        store.create("task",d.id(),d.name(),CdcApplication.JSON.writeValueAsString(d));
    }
    private static String revision(ControlStore.Record record){return EventCodec.digest(record.json());}
    private ControlStore.Record checkedRevision(String id,String expected)throws Exception{
        var record=store.get("task",id);
        if(expected==null||!revision(record).equals(expected))throw new IllegalStateException("Task definition changed; reload before editing");
        return record;
    }
    private boolean definitionEditable(ControlStore.Record record){
        return record.state().equals("DRAFT")&&!active.containsKey(record.id())&&!Files.exists(taskDirectory(record.id()),LinkOption.NOFOLLOW_LINKS);
    }
    public synchronized void editMetadata(String id,String name,String group,String expected)throws Exception{
        var record=checkedRevision(id,expected);
        var old=CdcApplication.JSON.readValue(record.json(),TaskDefinition.class);
        var next=old.withMetadata(name,group);
        if(!old.equals(next))store.replace("task",id,next.name(),CdcApplication.JSON.writeValueAsString(next));
    }
    public synchronized void editDraft(String id,TaskDefinition next,String expected)throws Exception{
        var record=checkedRevision(id,expected);
        if(next==null||!id.equals(next.id()))throw new IllegalArgumentException("Resource ID cannot change");
        if(!definitionEditable(record))throw new IllegalStateException("A started generation is immutable; copy it to a new task");
        checkDefinition(next);
        var old=CdcApplication.JSON.readValue(record.json(),TaskDefinition.class);
        if(!old.equals(next)){
            // The old validation identities must not describe a changed, unstarted definition.
            // If replacement fails, the old definition will be revalidated before starting.
            store.identities(id,null,null);
            store.replace("task",id,next.name(),CdcApplication.JSON.writeValueAsString(next));
        }
    }
    public synchronized void copy(String id,TaskDefinition next,String expected)throws Exception{
        var record=checkedRevision(id,expected);
        if(next==null||id.equals(next.id()))throw new IllegalArgumentException("Copy requires a new task ID");
        var old=CdcApplication.JSON.readValue(record.json(),TaskDefinition.class);
        TaskSpec original=old.resolve(connection(old.sourceConnectionId()),connection(old.sinkConnectionId()));
        TaskSpec candidate=checkDefinition(next);
        if(original.sink().equals(candidate.sink())||
            (old.sinkConnectionId().equals(next.sinkConnectionId())&&TaskDefinition.resource(original.sink()).equals(TaskDefinition.resource(candidate.sink()))))
            throw new IllegalArgumentException("Copy requires a different destination resource");
        Endpoint a=original.source(),b=candidate.source();
        if(old.sourceConnectionId().equals(next.sourceConnectionId())&&a.type().equals(b.type())){
            String identity=switch(a.type()){
                case "MYSQL","MARIADB"->"replicationServerId";
                case "POSTGRESQL"->"slot";
                case "KAFKA"->"groupId";
                default->"";
            };
            if(!identity.isEmpty()){
                String first=a.require(identity),second=b.require(identity);
                boolean same=Set.of("MYSQL","MARIADB").contains(a.type())?Long.parseLong(first)==Long.parseLong(second):first.equals(second);
                if(same)throw new IllegalArgumentException("Copy requires a distinct source replication identity");
            }
        }
        // Only create a stopped definition. Never copy, create or modify journal/checkpoint files.
        create(next);
    }
    /** Precheck the complete request before any writes. Each durable create is reported separately.
     * Exact retries are safe; a different definition under an existing ID is rejected.
     */
    public synchronized List<BatchResult> createBatch(List<TaskDefinition> definitions)throws Exception{
        if(definitions==null||definitions.isEmpty())throw new IllegalArgumentException("Choose tasks to create");
        Set<String> ids=new HashSet<>(),destinations=new HashSet<>(),clients=new HashSet<>();
        Map<String,TaskDefinition> existing=new HashMap<>();
        Map<String,Endpoint> connections=new HashMap<>();
        for(var row:store.list("task"))existing.put(row.id(),CdcApplication.JSON.readValue(row.json(),TaskDefinition.class));
        for(var d:definitions){
            if(d==null||!ids.add(d.id()))throw new IllegalArgumentException("Duplicate task identifier in batch");
            if(!connections.containsKey(d.sourceConnectionId()))connections.put(d.sourceConnectionId(),connection(d.sourceConnectionId()));
            if(!connections.containsKey(d.sinkConnectionId()))connections.put(d.sinkConnectionId(),connection(d.sinkConnectionId()));
            TaskSpec spec=checkDefinition(d,connections.get(d.sourceConnectionId()),connections.get(d.sinkConnectionId()));
            if(existing.containsKey(d.id())&&!existing.get(d.id()).equals(d))throw new IllegalStateException("Task ID already belongs to another definition");
            if(!existing.containsKey(d.id())&&Files.exists(taskDirectory(d.id()),LinkOption.NOFOLLOW_LINKS))throw new IllegalStateException("Task recovery directory already exists");
            String dest=d.sinkConnectionId()+":"+TaskDefinition.resource(spec.sink());
            if(!destinations.add(dest))throw new IllegalArgumentException("Repeated destination in batch");
            Endpoint src=spec.source();String ownerKey=switch(src.type()){
                case "MYSQL","MARIADB"->src.require("replicationServerId");
                case "POSTGRESQL"->src.require("slot");
                case "KAFKA"->src.require("groupId");
                default->"";
            };
            if(!ownerKey.isEmpty()&&!clients.add(d.sourceConnectionId()+":"+ownerKey))throw new IllegalArgumentException("Repeated source replication identity in batch");
        }
        List<BatchResult> result=new ArrayList<>();
        for(var d:definitions){
            if(existing.containsKey(d.id())){result.add(new BatchResult(d.id(),"UNCHANGED",null));continue;}
            try{store.create("task",d.id(),d.name(),CdcApplication.JSON.writeValueAsString(d));result.add(new BatchResult(d.id(),"CREATED",null));}
            catch(Exception e){result.add(failure(d.id(),e));}
        }
        return result;
    }
    public synchronized List<BatchResult> bulk(List<String> ids,String action,String group)throws Exception{
        if(ids==null||ids.isEmpty()||!Set.of("start","pause","stop","group").contains(action))throw new IllegalArgumentException("Invalid bulk action");
        if(action.equals("group"))group=TaskDefinition.normalizeGroup(group);
        Set<String> unique=new LinkedHashSet<>(ids);unique.forEach(ControlStore::id);
        List<BatchResult> result=new ArrayList<>();
        for(String id:unique){
            try{
                TaskDefinition d=definition(id);
                if(action.equals("group")){
                    if(d.group().equals(group)){result.add(new BatchResult(id,"UNCHANGED",null));continue;}
                    var next=d.withGroup(group);store.replace("task",id,next.name(),CdcApplication.JSON.writeValueAsString(next));
                    store.audit("GROUP_TASK",id,"OK");
                }else if(action.equals("start")){
                    if(active.containsKey(id)){result.add(new BatchResult(id,"UNCHANGED",null));continue;}start(id);
                }else{
                    // Do not clear retained errors or convert an inactive task into a paused one.
                    if(!active.containsKey(id)&&attempts.getOrDefault(id,new Attempt(0,0)).nextAt()==0){result.add(new BatchResult(id,"UNCHANGED",null));continue;}stop(id,action.equals("pause"));
                }
                result.add(new BatchResult(id,action.equals("group")?"UPDATED":"REQUESTED",null));
            }catch(Exception e){result.add(failure(id,e));}
        }
        return result;
    }
    public synchronized void connectionIdle(String id)throws Exception{
        Set<String> owned=new HashSet<>(active.keySet());attempts.forEach((task,a)->{if(a.nextAt()>0)owned.add(task);});
        for(String task:owned){TaskDefinition d=definition(task);if(id.equals(d.sourceConnectionId())||id.equals(d.sinkConnectionId()))throw new IllegalStateException("Pause tasks before editing their connection");}
    }
    public synchronized void updateConnection(String id,String name,Endpoint patch)throws Exception{
        connectionIdle(id);Endpoint old=connection(id);
        if(!old.type().equals(patch.type()))throw new IllegalArgumentException("Connector type cannot change");
        Map<String,String> merged=new LinkedHashMap<>(old.options());
        patch.options().forEach((k,v)->{boolean secret=k.toLowerCase(Locale.ROOT).matches(".*(password|secret|token|credential|jaas).*" )||k.equals("uri");if(!secret||!v.isEmpty())merged.put(k,v);});
        store.replace("connection",id,name,CdcApplication.JSON.writeValueAsString(new Endpoint(old.type(),merged)));
    }
    public TaskRunner.Validation validate(String id)throws Exception{return validateSpec(id,specification(id));}
    private TaskRunner.Validation validateSpec(String id,TaskSpec spec)throws Exception{
        TaskRunner.Validation v=TaskRunner.validate(spec,registry,!Files.exists(taskDirectory(id).resolve("journal.db")));
        synchronized(this){
            if(!spec.equals(specification(id)))throw new IllegalStateException("Task configuration changed during validation; retry preflight");
            guardGraph(id,v);store.identities(id,v.source().identity(),v.sink().identity());
        }
        store.audit("VALIDATE_TASK",id,"OK");return v;
    }
    private void guardGraph(String id,TaskRunner.Validation v)throws Exception{
        String source=v.source().identity(),target=v.sink().identity();Map<String,List<String>> graph=new HashMap<>();
        for(var r:store.list("task")){
            if(r.id().equals(id)||r.sourceIdentity()==null||r.sinkIdentity()==null)continue;
            graph.computeIfAbsent(r.sourceIdentity(),k->new ArrayList<>()).add(r.sinkIdentity());
            if(active.containsKey(r.id())&&r.sinkIdentity().equals(target))throw new IllegalStateException("Another active task owns this destination");
            Worker other=active.get(r.id());
            if(other!=null&&source.contains(":innodb:")&&r.sourceIdentity().contains(":innodb:")&&source.substring(0,source.indexOf(":innodb:")).equals(r.sourceIdentity().substring(0,r.sourceIdentity().indexOf(":innodb:")))){
                Worker owner=active.get(id);TaskSpec candidate=owner==null?specification(id):owner.spec;
                if(Long.parseLong(candidate.source().require("replicationServerId"))==Long.parseLong(other.spec.source().require("replicationServerId")))throw new IllegalStateException("Another active task owns this replication client ID");
            }
        }
        Set<String> seen=new HashSet<>();Deque<String> pending=new ArrayDeque<>();pending.add(target);
        while(!pending.isEmpty()){String at=pending.removeFirst();if(at.equals(source))throw new IllegalStateException("Task would create a replication cycle");if(seen.add(at))pending.addAll(graph.getOrDefault(at,List.of()));}
    }
    public synchronized void start(String id)throws Exception{startInternal(id,false);}
    private void startInternal(String id,boolean automatic)throws Exception{
        if(closing.get()||active.containsKey(id))throw new IllegalStateException("Task is already running or server is stopping");
        if(cleanupFences.contains(id))throw new IllegalStateException("Previous task cleanup failed; restart service and review recovery state");
        if(!automatic)attempts.remove(id);
        Worker worker=new Worker(id,specification(id));completed.remove(id);active.put(id,worker);
        try{store.state(id,"STARTING",null);store.audit(automatic?"AUTO_RETRY_TASK":"START_TASK",id,"REQUESTED");executor.submit(worker);}
        catch(Exception e){active.remove(id,worker);try{store.state(id,"STOPPED","START_REQUEST_FAILED");}catch(Exception ignored){}throw e;}
    }
    public synchronized void stop(String id,boolean pause)throws Exception{
        store.get("task",id);cancelPending(id);Worker worker=active.get(id);
        if(worker==null){if(cleanupFences.contains(id))throw new IllegalStateException("Previous task cleanup failed; restart service and review recovery state");String state=pause?"PAUSED":"STOPPED";store.state(id,state,null);try{operations.terminal(id,state,null);}catch(Exception ignored){}return;}
        worker.pause=pause;worker.stopping.set(true);if(worker.runner!=null)worker.runner.runtime().requestStop();
        store.state(id,pause?"PAUSING":"STOPPING",null);store.audit(pause?"PAUSE_TASK":"STOP_TASK",id,"REQUESTED");
    }
    public Map<String,Object> view(ControlStore.Record record)throws Exception{return view(record,null);}
    private Map<String,Object> view(ControlStore.Record record,Map<String,Endpoint> endpoints)throws Exception{
        TaskDefinition d=CdcApplication.JSON.readValue(record.json(),TaskDefinition.class);
        Map<String,Object> view=new LinkedHashMap<>();view.put("id",d.id());view.put("name",d.name());view.put("sourceConnectionId",d.sourceConnectionId());view.put("sinkConnectionId",d.sinkConnectionId());view.put("snapshotMode",d.snapshotMode());view.put("mapping",d.mapping());
        view.put("state",record.state());view.put("error",record.error());view.put("updated",record.updated());
        TaskSpec settings=d.resolve(endpoints==null?connection(d.sourceConnectionId()):Objects.requireNonNull(endpoints.get(d.sourceConnectionId())),endpoints==null?connection(d.sinkConnectionId()):Objects.requireNonNull(endpoints.get(d.sinkConnectionId())));
        view.put("definitionRevision",revision(record));view.put("definitionEditable",definitionEditable(record));view.put("group",d.group());view.put("sourceResource",TaskDefinition.resource(settings.source()));view.put("sinkResource",TaskDefinition.resource(settings.sink()));
        view.put("sourceOverrides",d.sourceOverrides());view.put("sinkOverrides",d.sinkOverrides());
        view.put("limits",Map.of("journalBytes",settings.journalBytes(),"journalEvents",settings.journalEvents(),"batchSize",settings.batchSize(),"maxFailures",settings.maxFailures()));
        Worker worker=active.get(d.id());TaskRuntime.Health health=completed.get(d.id());
        if(worker!=null&&worker.runner!=null){try{health=worker.runner.runtime().health();if(!worker.stopping.get())view.put("state",health.state());}catch(Exception ignored){}}
        if(worker==null&&health==null){
            Path journal=taskDirectory(d.id()).resolve("journal.db");
            if(Files.isRegularFile(journal,LinkOption.NOFOLLOW_LINKS)){
                try{
                    health=TaskRuntime.Health.retained(SqliteJournal.readStats(journal));
                    if(!active.containsKey(d.id()))completed.putIfAbsent(d.id(),health);
                }catch(Exception ignored){} // An unavailable journal is unknown, not zero.
            }
        }
        view.put("health",health);view.put("requiresServiceRestart",cleanupFences.contains(d.id()));Attempt a=attempts.get(d.id());view.put("nextRetryAt",a==null||a.nextAt()==0?null:a.nextAt());return view;
    }
    public List<Map<String,Object>> views()throws Exception{
        Map<String,Endpoint> endpoints=new HashMap<>();
        for(var c:store.list("connection"))endpoints.put(c.id(),CdcApplication.JSON.readValue(c.json(),Endpoint.class));
        List<Map<String,Object>> result=new ArrayList<>();for(var r:store.list("task"))result.add(view(r,endpoints));return result;
    }
    private boolean targetCreationAllowed(ControlStore.Record record,TaskDefinition definition)throws Exception{
        if(active.containsKey(record.id())||cleanupFences.contains(record.id())||record.sinkIdentity()!=null||
            attempts.getOrDefault(record.id(),new Attempt(0,0)).nextAt()>0||
            Files.exists(taskDirectory(record.id()),LinkOption.NOFOLLOW_LINKS))return false;
        try{connectionIdle(definition.sinkConnectionId());}catch(IllegalStateException e){return false;}
        return Set.of("DRAFT","STOPPED","PAUSED","BLOCKED").contains(record.state());
    }
    private StructurePlan.Prepared structurePlan(ControlStore.Record record,TaskDefinition definition,TaskSpec spec)throws Exception{
        if(!SqlStructure.supported(spec.source().type())||!SqlStructure.supported(spec.sink().type())||
            SqlStructure.mysql(spec.source().type())!=SqlStructure.mysql(spec.sink().type()))throw new IllegalArgumentException("SQL structure preparation is unsupported for this connector pair");
        // Compare actual catalogs; no sink or capture worker is opened.
        var source=registry.get(spec.source().type()).sqlStructure(spec.source(),ConnectorProvider.Role.SOURCE);
        var target=registry.get(spec.sink().type()).sqlStructure(spec.sink(),ConnectorProvider.Role.SINK);
        return StructurePlan.build(spec,revision(record),source,target,targetCreationAllowed(record,definition));
    }
    public synchronized StructurePlan structure(String id)throws Exception{
        var record=store.get("task",id);var definition=CdcApplication.JSON.readValue(record.json(),TaskDefinition.class);
        return structurePlan(record,definition,definition.resolve(connection(definition.sourceConnectionId()),connection(definition.sinkConnectionId()))).plan();
    }
    public synchronized StructurePlan createTarget(String id,String expectedRevision,boolean confirm)throws Exception{
        if(!confirm||expectedRevision==null)throw new IllegalArgumentException("Explicit target creation confirmation is required");
        var record=store.get("task",id);var definition=CdcApplication.JSON.readValue(record.json(),TaskDefinition.class);
        if(!targetCreationAllowed(record,definition))throw new IllegalStateException("Existing generation or active connection prevents target creation");
        var spec=definition.resolve(connection(definition.sourceConnectionId()),connection(definition.sinkConnectionId()));
        var prepared=structurePlan(record,definition,spec);
        if(!prepared.plan().canCreate()||!prepared.plan().revision().equals(expectedRevision))
            throw new IllegalStateException("Target schema plan changed; inspect and confirm again");
        try{
            registry.get(spec.sink().type()).createSqlTable(spec.sink(),prepared.target(),prepared.plan().desired());
        }catch(Exception failure){try{store.audit("CREATE_TARGET_TABLE",id,"FAILED_REVIEW_TARGET");}catch(Exception ignored){}throw failure;}
        store.audit("CREATE_TARGET_TABLE",id,"CREATED");
        return structurePlan(record,definition,spec).plan();
    }
    public synchronized void limits(String id,long bytes,long events,int batch,int failures)throws Exception{
        if(active.containsKey(id))throw new IllegalStateException("Pause the task before changing resource limits");
        TaskDefinition old=definition(id);TaskSpec current=specification(id);
        var next=old.withLimits(
            bytes==0?current.journalBytes():bytes,events==0?current.journalEvents():events,batch==0?current.batchSize():batch,failures==0?current.maxFailures():failures);
        TaskSpec validated=next.resolve(connection(next.sourceConnectionId()),connection(next.sinkConnectionId()));Path journal=taskDirectory(id).resolve("journal.db");
        if(Files.exists(journal))try(var j=new SqliteJournal(journal,current.journalBytes(),current.journalEvents())){
            var stats=j.stats();if(validated.journalBytes()<stats.bytes()||validated.journalEvents()<stats.total())throw new IllegalArgumentException("New limits are below retained journal usage");
        }
        store.replace("task",id,next.name(),CdcApplication.JSON.writeValueAsString(next));store.audit("UPDATE_LIMITS",id,"OK");
    }
    public synchronized Map<String,Object> compare(String id,boolean sourceQuiescent,int maxRows)throws Exception{
        if(!sourceQuiescent)throw new IllegalArgumentException("Stop source writes before a consistency comparison");
        if(active.containsKey(id))throw new IllegalStateException("Pause the task after draining its queue before comparison");
        if(maxRows<1||maxRows>100000)throw new IllegalArgumentException("Comparison limit must be between 1 and 100000");
        TaskSpec spec=specification(id);Path journal=taskDirectory(id).resolve("journal.db");
        if(Files.exists(journal))try(var j=new SqliteJournal(journal,spec.journalBytes(),spec.journalEvents())){if(j.stats().pending()!=0)throw new IllegalStateException("Drain all pending events before comparison");}
        var a=registry.get(spec.source().type());var b=registry.get(spec.sink().type());
        var beforeA=a.inspect(spec.source(),ConnectorProvider.Role.SOURCE);var beforeB=b.inspect(spec.sink(),ConnectorProvider.Role.SINK);
        List<Map<String,Object>> source=a.readRows(spec.source(),maxRows+1),target=b.readRows(spec.sink(),maxRows+1);
        if(source.size()>maxRows||target.size()>maxRows)return Map.of("complete",false,"consistent",false,"reason","ROW_LIMIT_EXCEEDED","maxRows",maxRows);
        List<String> keys=beforeB.keyFields();if(keys.isEmpty()&&spec.sink().type().equals("CLICKHOUSE"))keys=beforeA.keyFields().stream().map(spec.mapping()::targetField).toList();
        if(keys.isEmpty())throw new IllegalArgumentException("Comparison requires explicit stable keys");
        boolean bson=spec.sink().type().equals("MONGODB"),ordered=bson||(spec.source().type().equals("MONGODB")&&spec.sink().type().equals("CLICKHOUSE"));
        List<Map<String,Object>> mapped=source.stream().map(row->spec.mapping().row(row,false)).map(row->bson?mongoRow(row):row).toList();
        if(bson)target=target.stream().map(TaskManager::mongoRow).toList();
        Map<String,String> expected=index(mapped,keys,ordered),actual=index(target,keys,ordered);
        List<String> missing=new ArrayList<>(),extra=new ArrayList<>(),different=new ArrayList<>();
        expected.forEach((k,v)->{if(!actual.containsKey(k))missing.add(k);else if(!actual.get(k).equals(v))different.add(k);});
        actual.keySet().forEach(k->{if(!expected.containsKey(k))extra.add(k);});
        var afterA=a.inspect(spec.source(),ConnectorProvider.Role.SOURCE);var afterB=b.inspect(spec.sink(),ConnectorProvider.Role.SINK);
        if(!beforeA.identity().equals(afterA.identity())||!beforeA.schemaFingerprint().equals(afterA.schemaFingerprint())||!beforeB.identity().equals(afterB.identity())||!beforeB.schemaFingerprint().equals(afterB.schemaFingerprint()))throw new IllegalStateException("Resource changed during comparison");
        store.audit("COMPARE_TASK",id,"COMPLETE");
        return Map.of("complete",true,"consistent",missing.isEmpty()&&extra.isEmpty()&&different.isEmpty(),"sourceCount",source.size(),"targetCount",target.size(),
            "missing",missing.size(),"extra",extra.size(),"different",different.size(),"sampleKeyHashes",Map.of("missing",missing.stream().limit(20).toList(),"extra",extra.stream().limit(20).toList(),"different",different.stream().limit(20).toList()),"scope","User-confirmed quiescent source; independent bounded reads, not a distributed snapshot");
    }
    private static Map<String,Object> mongoRow(Map<String,Object> row){
        Map<String,Object> canonical=com.cdcex.mongodb.BsonValues.map(com.cdcex.mongodb.BsonValues.document(row));
        Map<String,Object> out=new LinkedHashMap<>();if(canonical.containsKey("_id"))out.put("_id",canonical.get("_id"));canonical.forEach(out::put);return out;
    }
    private static Map<String,String> index(List<Map<String,Object>> rows,List<String> keys,boolean ordered){
        Map<String,String> result=new HashMap<>();for(var row:rows){Map<String,Object> key=new LinkedHashMap<>();for(String k:keys){if(!row.containsKey(k)||row.get(k)==null)throw new IllegalStateException("Comparison row lacks a key");key.put(k,row.get(k));}
            String digest=EventCodec.digest(normalize(key));if(result.put(digest,ordered?EventCodec.payloadDigest(normalize(row)):EventCodec.digest(normalize(row)))!=null)throw new IllegalStateException("Comparison key is not unique");}return result;
    }
    private static Object normalize(Object value){
        if(value instanceof Number n)return Map.of("$comparisonNumber",new java.math.BigDecimal(n.toString()).stripTrailingZeros().toPlainString());
        if(value instanceof Map<?,?> m){Map<String,Object> out=new LinkedHashMap<>();m.forEach((k,v)->out.put(k.toString(),normalize(v)));return out;}
        if(value instanceof List<?> l)return l.stream().map(TaskManager::normalize).toList();return value;
    }
    private final class Worker implements Runnable{
        final String id;final TaskSpec spec;final String epoch=UUID.randomUUID().toString();final AtomicBoolean stopping=new AtomicBoolean();volatile TaskRunner runner;volatile boolean pause;
        Worker(String id,TaskSpec spec){this.id=id;this.spec=spec;}
        public void run(){
            String state="STOPPED",error=null;boolean opening=false,retryable=false;
            try{
                validateSpec(id,spec);if(stopping.get())return;
                opening=true;
                runner=TaskRunner.open(spec,taskDirectory(id),registry);
                synchronized(TaskManager.this){
                    if(stopping.get())runner.runtime().requestStop();
                    else store.state(id,"CAPTURING",null);
                }
                runner.run();state=pause?"PAUSED":"STOPPED";
            }catch(Exception e){
                state="BLOCKED";var failure=Failure.describe(e);error=failure.code()+": "+failure.message();
                retryable=(!opening||(runner!=null&&runner.runtime().shutdownComplete()))&&
                    Files.isRegularFile(taskDirectory(id).resolve("journal.db"),LinkOption.NOFOLLOW_LINKS)&&RecoveryEligibility.transientNetwork(e);
                System.err.println("Task "+id+" blocked ["+failure.code()+"] at "+failure.location());
            }
            finally{
                boolean cleanupFailed=false;
                if(runner!=null){
                    try{completed.put(id,runner.runtime().health());}catch(Exception ignored){}
                    cleanupFailed=!runner.runtime().shutdownComplete();
                    try{runner.close();}catch(Exception e){cleanupFailed=true;}
                    if(cleanupFailed){state="BLOCKED";error="STATE_CLOSE_FAILED";retryable=false;}
                }
                // Stop/start and the terminal state transition share the manager lock.
                // A late pause must not overwrite the completed worker with PAUSING.
                synchronized(TaskManager.this){
                    String terminal=stopping.get()&&error==null?(pause?"PAUSED":"STOPPED"):state;
                    if(cleanupFailed)cleanupFences.add(id);
                    boolean persisted=false;
                    try{store.state(id,terminal,error);persisted=true;store.audit("TASK_FINISHED",id,error==null?terminal:error);}catch(Exception ignored){}
                    finally{active.remove(id,this);}
                    try{operations.terminal(id,terminal,error);}catch(Exception ignored){operations.collectionFailed();}
                    if(persisted&&retryable&&terminal.equals("BLOCKED")&&!stopping.get()&&!closing.get()){
                        try{scheduleRecovery(id);}catch(Exception ignored){operations.collectionFailed();}
                    }
                }
            }
        }
    }
    @Override public void close()throws Exception{
        closing.set(true);maintenance.shutdownNow();
        if(!maintenance.awaitTermination(15,TimeUnit.SECONDS))System.err.println("Operational maintenance shutdown delayed");
        for(String id:List.copyOf(active.keySet()))stop(id,true);executor.shutdown();
        if(!executor.awaitTermination(45,TimeUnit.SECONDS)){executor.shutdownNow();throw new IllegalStateException("Task shutdown timeout; recovery inspection required");}
    }
}
