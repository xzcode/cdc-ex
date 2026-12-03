package com.cdcex.server;

import com.cdcex.core.*;
import com.cdcex.debezium.AtomicOffsetStore;
import com.cdcex.mysql.MysqlProvider;
import com.cdcex.runtime.*;
import com.cdcex.storage.SqliteJournal;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** One native stream, independently durable queues. The native receiver returns only after every routed append succeeds. */
final class SharedCaptureRunner implements AutoCloseable {
    private record Prepared(TaskSpec spec,TaskRunner.Validation validation){}
    private final SharedCaptureSpec spec;
    private final ServerConfiguration.Ownership ownership;
    private final FileChannel rootChannel;
    private final FileLock rootLock;
    private final SourceConnector source;
    private final Map<String,Lane> lanes;
    private final AtomicBoolean stopping=new AtomicBoolean(),sourceClosing=new AtomicBoolean();
    private volatile boolean cleanupFailed,workersStopped=true;
    private SharedCaptureRunner(SharedCaptureSpec spec,ServerConfiguration.Ownership ownership,FileChannel rootChannel,FileLock rootLock,SourceConnector source,Map<String,Lane> lanes){
        this.spec=spec;this.ownership=ownership;this.rootChannel=rootChannel;this.rootLock=rootLock;this.source=source;this.lanes=lanes;
    }
    private static void directory(Path path)throws Exception{
        if(Files.isSymbolicLink(path))throw new IllegalStateException("Invalid shared recovery directory");
        TaskRunner.privateDirectory(path);
    }
    static SharedCaptureRunner open(SharedCaptureSpec spec,Path root,ConnectorRegistry registry)throws Exception{
        ServerConfiguration.Ownership owner=null;FileChannel rootChannel=null;FileLock rootLock=null;SourceConnector source=null;
        Map<String,Lane> lanes=new LinkedHashMap<>();
        try{
            directory(root);
            owner=new ServerConfiguration.Ownership(root);
            Path lockPath=root.resolve("task.lock");
            if(Files.isSymbolicLink(lockPath))throw new IllegalStateException("Invalid shared recovery lock");
            rootChannel=FileChannel.open(lockPath,StandardOpenOption.CREATE,StandardOpenOption.WRITE);
            rootLock=rootChannel.tryLock();if(rootLock==null)throw new IllegalStateException("Shared recovery directory is already owned");
            Path manifest=root.resolve("shared-generation"),capture=root.resolve("capture"),members=root.resolve("members");
            boolean fresh=!Files.exists(manifest,LinkOption.NOFOLLOW_LINKS);
            if(fresh){
                try(var paths=Files.list(root)){
                    if(paths.anyMatch(p->!Set.of("task.lock","server.lock").contains(p.getFileName().toString())))throw new IllegalStateException("Existing recovery state cannot become a shared generation");
                }
            }else{
                if(!Files.isRegularFile(manifest,LinkOption.NOFOLLOW_LINKS)||Files.size(manifest)>256||!Files.isDirectory(capture,LinkOption.NOFOLLOW_LINKS)||!Files.isDirectory(members,LinkOption.NOFOLLOW_LINKS))throw new IllegalStateException("Incomplete shared recovery state");
                try(var paths=Files.list(members)){
                    if(!new HashSet<>(paths.map(p->p.getFileName().toString()).toList()).equals(new HashSet<>(spec.members().stream().map(TaskSpec::id).toList())))throw new IllegalStateException("Shared generation membership changed");
                }
            }
            // Validate every destination and every physical source before creating any journal.
            List<Prepared> prepared=new ArrayList<>();Set<String> sourceIds=new HashSet<>(),sinkIds=new HashSet<>();
            List<Object> fingerprints=new ArrayList<>();
            for(var member:spec.members()){
                var validation=TaskRunner.validate(member,registry,fresh);
                if(!sourceIds.add(validation.source().identity())||!sinkIds.add(validation.sink().identity()))throw new IllegalStateException("Duplicate physical source or destination in shared group");
                prepared.add(new Prepared(member,validation));
                fingerprints.add(List.of(member.id(),member.fingerprint(validation.source(),validation.sink())));
            }
            // No member may write into another member's source. Stronger than cycle rejection.
            if(!Collections.disjoint(sourceIds,sinkIds))throw new IllegalStateException("Shared capture group may not target its selected source tables");
            String fingerprint=EventCodec.digest(List.of("ex-cdc-shared-capture-v1",spec.id(),fingerprints));
            if(!fresh&&!Files.readString(manifest).equals(fingerprint+"\n"))throw new IllegalStateException("Shared generation configuration or membership changed");
            if(fresh){directory(capture);directory(members);}
            var first=spec.members().getFirst();
            source=((MysqlProvider)registry.get(first.source().type())).openSharedSource(spec.members().stream().map(TaskSpec::source).toList(),new ConnectorProvider.SourceContext(capture,"group-"+spec.id(),first.snapshotMode(),fresh));
            for(var p:prepared){
                TaskSpec member=p.spec();Path dir=members.resolve(member.id());
                if(!fresh&&(!Files.isDirectory(dir,LinkOption.NOFOLLOW_LINKS)||!Files.isRegularFile(dir.resolve("journal.db"),LinkOption.NOFOLLOW_LINKS)))throw new IllegalStateException("Missing shared member journal");
                directory(dir);Lane lane=Lane.open(member,p.validation(),dir,registry,fresh);lanes.put(member.source().require("table"),lane);
            }
            if(fresh)AtomicOffsetStore.writeAtomic(manifest,(fingerprint+"\n").getBytes(StandardCharsets.UTF_8));
            return new SharedCaptureRunner(spec,owner,rootChannel,rootLock,source,lanes);
        }catch(Exception e){
            if(source!=null)try{source.close();}catch(Exception ignored){}
            for(Lane lane:lanes.values())try{lane.close();}catch(Exception ignored){}
            if(rootLock!=null)try{rootLock.close();}catch(Exception ignored){}
            if(rootChannel!=null)try{rootChannel.close();}catch(Exception ignored){}
            if(owner!=null)try{owner.close();}catch(Exception ignored){}
            throw e;
        }
    }
    private static final class Lane implements AutoCloseable{
        final TaskSpec spec;final FileChannel channel;final FileLock lock;final SqliteJournal journal;final MappedSink sink;
        volatile boolean blocked;
        Lane(TaskSpec spec,FileChannel channel,FileLock lock,SqliteJournal journal,MappedSink sink){this.spec=spec;this.channel=channel;this.lock=lock;this.journal=journal;this.sink=sink;}
        static Lane open(TaskSpec spec,TaskRunner.Validation validation,Path dir,ConnectorRegistry registry,boolean fresh)throws Exception{
            FileChannel channel=null;FileLock lock=null;SqliteJournal journal=null;MappedSink sink=null;
            try{
                Path lockPath=dir.resolve("task.lock");
                if(Files.isSymbolicLink(lockPath))throw new IllegalStateException("Invalid member lock");
                channel=FileChannel.open(lockPath,StandardOpenOption.CREATE,StandardOpenOption.WRITE);
                lock=channel.tryLock();if(lock==null)throw new IllegalStateException("Shared member directory is already owned");
                journal=new SqliteJournal(dir.resolve("journal.db"),spec.journalBytes(),spec.journalEvents());
                if(!fresh&&journal.metadata("fingerprint")==null)throw new IllegalStateException("Uninitialized shared member journal");
                // Distinct from the ordinary per-task generation, preventing independent CLI reuse.
                journal.initialize(EventCodec.digest(List.of("ex-cdc-shared-member-v1",spec.fingerprint(validation.source(),validation.sink()))));
                sink=new MappedSink(registry.get(spec.sink().type()).openSink(spec.sink(),new ConnectorProvider.SinkContext(dir,spec.id(),fresh)),spec.mapping(),spec.sink());
                return new Lane(spec,channel,lock,journal,sink);
            }catch(Exception e){
                if(sink!=null)try{sink.close();}catch(Exception ignored){}
                if(journal!=null)try{journal.close();}catch(Exception ignored){}
                if(lock!=null)try{lock.close();}catch(Exception ignored){}
                if(channel!=null)try{channel.close();}catch(Exception ignored){}
                throw e;
            }
        }
        void deliver(AtomicBoolean stopping){
            int failures=0;
            try{
                while(!stopping.get()){
                    var batch=journal.next(spec.batchSize());
                    if(batch.isEmpty()){Thread.sleep(150);continue;}
                    try{sink.applySequenced(batch.stream().map(e->new SequencedSinkConnector.Delivery(e.sequence(),e.event())).toList());}
                    catch(Exception failure){
                        if(++failures>=spec.maxFailures())throw failure;
                        Thread.sleep(Math.min(5000,250L*failures));continue;
                    }
                    journal.acknowledge(batch);journal.compact();failures=0;
                }
            }catch(InterruptedException e){Thread.currentThread().interrupt();}
            catch(Exception e){blocked=true;System.err.println("Shared member "+spec.id()+" blocked ["+Failure.describe(e).code()+"]");}
        }
        @Override public void close()throws Exception{
            try{sink.close();}finally{try{journal.close();}finally{try{lock.close();}finally{channel.close();}}}
        }
    }
    private void route(List<ChangeEvent> batch)throws Exception{
        Map<Lane,List<ChangeEvent>> routes=new LinkedHashMap<>();long bytes=0;
        for(ChangeEvent event:batch){
            Lane lane=lanes.get(event.table());
            if(lane==null||!lane.spec.source().require("database").equals(event.database())||!Set.of(ChangeEvent.Operation.SNAPSHOT,ChangeEvent.Operation.INSERT,ChangeEvent.Operation.UPDATE,ChangeEvent.Operation.DELETE).contains(event.operation()))throw new IllegalStateException("Unexpected shared capture event");
            long size=EventCodec.json(event).getBytes(StandardCharsets.UTF_8).length;
            if(size>8L*1024*1024||(bytes+=size)>64L*1024*1024)throw new IllegalStateException("Shared capture batch byte limit exceeded");
            routes.computeIfAbsent(lane,key->new ArrayList<>()).add(event);
        }
        // If a later append fails, the entire native batch is unacknowledged. Earlier durable
        // appends replay with their original event IDs; each journal's permanent receipts deduplicate.
        for(var route:routes.entrySet()){
            Lane lane=route.getKey();
            while(true){
                try{lane.journal.append(route.getValue());break;}
                catch(SqliteJournal.CapacityException full){
                    if(stopping.get()||lane.blocked||lane.journal.stats().pending()==0)throw full;
                    Thread.sleep(250);
                }
            }
        }
        if(!stopping.get()&&lanes.values().stream().allMatch(lane->lane.blocked))throw new IllegalStateException("All shared delivery members blocked");
    }
    void requestStop(){
        stopping.set(true);
        if(sourceClosing.compareAndSet(false,true))try{source.close();}catch(Exception e){cleanupFailed=true;System.err.println("Shared source cleanup failed; review before restart");}
    }
    void run()throws Exception{
        ExecutorService deliveries=Executors.newVirtualThreadPerTaskExecutor();workersStopped=false;
        try{
            for(Lane lane:lanes.values())deliveries.submit(()->lane.deliver(stopping));
            System.out.println("EX CDC shared capture started: "+spec.id()+"; native streams=1; members="+lanes.size());
            source.run(this::route);
            if(!stopping.get())throw new IllegalStateException("Shared source stopped unexpectedly");
        }finally{
            requestStop();
            deliveries.shutdown();
            if(!deliveries.awaitTermination(30,TimeUnit.SECONDS)){
                deliveries.shutdownNow();
                if(!deliveries.awaitTermination(15,TimeUnit.SECONDS))throw new IllegalStateException("Shared delivery cleanup timeout");
            }
            workersStopped=true;
            if(cleanupFailed)throw new IllegalStateException("Shared source cleanup failed");
        }
    }
    @Override public void close()throws Exception{
        requestStop();
        if(!workersStopped)throw new IllegalStateException("Shared worker cleanup incomplete");
        Exception failure=null;
        for(Lane lane:lanes.values())try{lane.close();}catch(Exception e){if(failure==null)failure=e;else failure.addSuppressed(e);}
        try{rootLock.close();}finally{try{rootChannel.close();}finally{ownership.close();}}
        if(failure!=null)throw failure;
    }
}
