package com.cdcex.server;

import com.cdcex.runtime.TaskRuntime;
import com.cdcex.storage.ControlStore;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.*;
import java.util.*;

/** Node-local operational state. Contains no connection definitions, credentials or event payloads. */
public final class OperationsStore implements AutoCloseable {
    public record Policy(boolean enabled,int maxAttempts,int initialDelaySeconds){
        public Policy {
            if(maxAttempts<1||maxAttempts>10||initialDelaySeconds<5||initialDelaySeconds>300)
                throw new IllegalArgumentException("Invalid automatic recovery policy");
        }
    }
    public record Observation(String id,String state,String error,boolean active,String epoch,TaskRuntime.Health health){}
    public record Point(long at,Double capturedPerSecond,Double deliveredPerSecond,Long pending,
                        Long lastDeliveryDelayMillis,int active,int sampled,int sampleCount,boolean complete){}
    public record History(long from,long to,long bucketMillis,int intervalSeconds,int retentionDays,String collectionStatus,List<Point> points){}
    public record Alert(long id,String taskId,String condition,String code,long openedAt,long lastSeenAt,Long acknowledgedAt,Long closedAt){}
    public record Alerts(long total,List<Alert> items){}
    private record Baseline(String epoch,long nanos,long captured,long delivered){}
    private record Sample(String task,long at,Double captured,Double delivered,Long pending,Long delay,int active,int sampled){}
    private static final Policy DEFAULT=new Policy(false,3,10);
    private final Connection db;
    private final Path file;
    private final int interval,retention;
    private final long budget;
    private Map<String,Baseline> baselines=new HashMap<>();
    private volatile String status="STARTING";
    private Set<String> notificationChannels=Set.of();

    public OperationsStore(Path directory,int interval,int retention,int maxMiB)throws Exception{
        if(interval<5||interval>300||retention<1||retention>90||maxMiB<16||maxMiB>4096)
            throw new IllegalArgumentException("Invalid monitoring retention or storage settings");
        this.interval=interval;this.retention=retention;budget=maxMiB*1048576L;
        file=directory.resolve("operations.db");
        if(Files.isSymbolicLink(file))throw new IllegalStateException("Invalid operations database path");
        boolean fresh=!Files.exists(file,LinkOption.NOFOLLOW_LINKS);
        Class.forName("org.sqlite.JDBC");
        db=DriverManager.getConnection("jdbc:sqlite:"+file.toAbsolutePath());
        try(Statement s=db.createStatement()){
            if(fresh)s.execute("PRAGMA auto_vacuum=INCREMENTAL");
            s.execute("PRAGMA journal_mode=WAL");s.execute("PRAGMA synchronous=FULL");s.execute("PRAGMA busy_timeout=2000");
            s.execute("CREATE TABLE IF NOT EXISTS recovery_policy(task TEXT PRIMARY KEY,enabled INTEGER NOT NULL,attempts INTEGER NOT NULL,delay INTEGER NOT NULL)");
            s.execute("CREATE TABLE IF NOT EXISTS samples(task TEXT NOT NULL,at INTEGER NOT NULL,captured REAL,delivered REAL,pending INTEGER,delay INTEGER,active INTEGER NOT NULL,sampled INTEGER NOT NULL,PRIMARY KEY(task,at))");
            s.execute("CREATE INDEX IF NOT EXISTS samples_at ON samples(at)");
            s.execute("CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY AUTOINCREMENT,task TEXT NOT NULL,condition TEXT NOT NULL,code TEXT NOT NULL,opened INTEGER NOT NULL,seen INTEGER NOT NULL,ack INTEGER,closed INTEGER)");
            s.execute("CREATE UNIQUE INDEX IF NOT EXISTS alert_open ON alerts(task,condition) WHERE closed IS NULL");
            s.execute("CREATE INDEX IF NOT EXISTS alerts_closed ON alerts(closed)");
            s.execute("CREATE TABLE IF NOT EXISTS notification_outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,event_id TEXT NOT NULL UNIQUE,alert_id INTEGER NOT NULL,channel_key TEXT NOT NULL,task TEXT NOT NULL,condition TEXT NOT NULL,code TEXT NOT NULL,opened INTEGER NOT NULL,status TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,next_at INTEGER NOT NULL,updated INTEGER NOT NULL,error TEXT,UNIQUE(alert_id,channel_key))");
            s.execute("CREATE INDEX IF NOT EXISTS notification_due ON notification_outbox(status,next_at,id)");
        }catch(Exception e){db.close();throw e;}
        if(Files.getFileStore(file).supportsFileAttributeView("posix"))Files.setPosixFilePermissions(file,PosixFilePermissions.fromString("rw-------"));
    }
    public int interval(){return interval;}
    public void collectionFailed(){status="UNAVAILABLE";}
    public synchronized Policy policy(String id)throws Exception{
        ControlStore.id(id);
        try(var q=db.prepareStatement("SELECT enabled,attempts,delay FROM recovery_policy WHERE task=?")){
            q.setString(1,id);try(var r=q.executeQuery()){return r.next()?new Policy(r.getBoolean(1),r.getInt(2),r.getInt(3)):DEFAULT;}
        }
    }
    public synchronized Policy policy(String id,Policy policy)throws Exception{
        ControlStore.id(id);Objects.requireNonNull(policy);
        try(var q=db.prepareStatement("INSERT INTO recovery_policy(task,enabled,attempts,delay) VALUES(?,?,?,?) ON CONFLICT(task) DO UPDATE SET enabled=excluded.enabled,attempts=excluded.attempts,delay=excluded.delay")){
            q.setString(1,id);q.setBoolean(2,policy.enabled());q.setInt(3,policy.maxAttempts());q.setInt(4,policy.initialDelaySeconds());q.executeUpdate();
        }return policy;
    }
    private static String code(String value){
        if(value==null)return "OPERATION_FAILED";
        int colon=value.indexOf(':');String first=colon<0?value:value.substring(0,colon);
        return first.matches("[A-Z0-9_]{1,80}")?first:"OPERATION_FAILED";
    }
    private void closeAlerts(String id,String except,long now)throws SQLException{
        try(var q=db.prepareStatement("UPDATE alerts SET closed=? WHERE task=? AND closed IS NULL AND condition<>?")){
            q.setLong(1,now);q.setString(2,id);q.setString(3,except);q.executeUpdate();
        }
    }
    private void observe(String id,String state,String error,long now)throws SQLException{
        String condition=switch(state){case "BLOCKED"->"TASK_BLOCKED";case "RETRYING"->"DELIVERY_RETRY";default->"";};
        if(condition.isEmpty()){
            if(Set.of("CAPTURING","PAUSED","STOPPED").contains(state))closeAlerts(id,"",now);
            return;
        }
        String safe=code(error);
        closeAlerts(id,condition,now);
        // A new error code is a new alert; acknowledging a previous failure must not acknowledge it.
        try(var q=db.prepareStatement("UPDATE alerts SET closed=? WHERE task=? AND condition=? AND closed IS NULL AND code<>?")){
            q.setLong(1,now);q.setString(2,id);q.setString(3,condition);q.setString(4,safe);q.executeUpdate();
        }
        try(var q=db.prepareStatement("INSERT INTO alerts(task,condition,code,opened,seen) VALUES(?,?,?,?,?) ON CONFLICT(task,condition) WHERE closed IS NULL DO UPDATE SET seen=MAX(seen,excluded.seen)")){
            q.setString(1,id);q.setString(2,condition);q.setString(3,safe);q.setLong(4,now);q.setLong(5,now);q.executeUpdate();
        }
        if(!notificationChannels.isEmpty()){
            try(var q=db.prepareStatement("INSERT OR IGNORE INTO notification_outbox(event_id,alert_id,channel_key,task,condition,code,opened,status,next_at,updated) SELECT ?,id,?,task,condition,code,opened,'PENDING',?,? FROM alerts WHERE task=? AND condition=? AND closed IS NULL AND opened=?")){
                for(String channel:notificationChannels){
                    q.setString(1,UUID.randomUUID().toString());q.setString(2,channel);q.setLong(3,now);q.setLong(4,now);q.setString(5,id);q.setString(6,condition);q.setLong(7,now);q.executeUpdate();
                }
            }
        }
    }
    public synchronized void terminal(String id,String state,String error)throws Exception{
        ControlStore.id(id);transaction(()->observe(id,state,error,System.currentTimeMillis()));
    }
    public synchronized void acknowledge(long id)throws Exception{
        if(id<1)throw new IllegalArgumentException("Invalid alert ID");
        try(var q=db.prepareStatement("UPDATE alerts SET ack=COALESCE(ack,?) WHERE id=?")){
            q.setLong(1,System.currentTimeMillis());q.setLong(2,id);
            if(q.executeUpdate()!=1)throw new NoSuchElementException("Alert not found");
        }
    }
    public synchronized Alerts alerts(boolean openOnly,int limit)throws Exception{
        if(limit<1||limit>1000)throw new IllegalArgumentException("Invalid alert response limit");
        String filter=openOnly?" WHERE closed IS NULL":"";
        long count;List<Alert> rows=new ArrayList<>();
        try(var q=db.createStatement();var r=q.executeQuery("SELECT COUNT(*) FROM alerts"+filter)){r.next();count=r.getLong(1);}
        try(var q=db.prepareStatement("SELECT id,task,condition,code,opened,seen,ack,closed FROM alerts"+filter+" ORDER BY (closed IS NULL) DESC,seen DESC,id DESC LIMIT ?")){
            q.setInt(1,limit);try(var r=q.executeQuery()){while(r.next())rows.add(new Alert(r.getLong(1),r.getString(2),r.getString(3),r.getString(4),r.getLong(5),r.getLong(6),nullableLong(r,7),nullableLong(r,8)));}
        }return new Alerts(count,List.copyOf(rows));
    }
    @FunctionalInterface private interface Action {void run()throws Exception;}
    private void transaction(Action action)throws Exception{
        db.setAutoCommit(false);
        try{action.run();db.commit();}
        catch(Exception e){db.rollback();throw e;}finally{db.setAutoCommit(true);}
    }
    private long pragma(String name)throws SQLException{
        try(var s=db.createStatement();var r=s.executeQuery("PRAGMA "+name)){r.next();return r.getLong(1);}
    }
    public synchronized void sample(List<Observation> observations,long now,long nanos)throws Exception{
        Map<String,Baseline> next=new HashMap<>();
        List<Sample> rows=new ArrayList<>();
        int active=0,sampled=0;double captured=0,delivered=0;long pending=0;Long delay=null;boolean pendingKnown=true;
        for(var o:observations){
            if(!o.active())continue;
            active++;Double c=null,d=null;Long p=null,age=null;
            if(o.health()!=null&&o.epoch()!=null){
                var j=o.health().journal();p=j.pending();age=o.health().lastDeliveryDelayMillis();
                if(age!=null)delay=delay==null?age:Math.max(delay,age);
                long sent=j.total()-j.pending();
                Baseline prev=baselines.get(o.id());
                next.put(o.id(),new Baseline(o.epoch(),nanos,j.total(),sent));
                if(prev!=null&&prev.epoch().equals(o.epoch())&&nanos>prev.nanos()&&nanos-prev.nanos()<=interval*3_000_000_000L&&j.total()>=prev.captured()&&sent>=prev.delivered()){
                    double elapsed=(nanos-prev.nanos())/1_000_000_000.0;
                    c=(j.total()-prev.captured())/elapsed;d=(sent-prev.delivered())/elapsed;
                    captured+=c;delivered+=d;sampled++;
                }
            }
            if(p==null)pendingKnown=false;else pending=Math.addExact(pending,p);
            rows.add(new Sample(o.id(),now,c,d,p,age,1,c==null?0:1));
        }
        baselines=next;
        rows.add(new Sample("",now,active==0||sampled>0?captured:null,active==0||sampled>0?delivered:null,pendingKnown?pending:null,delay,active,sampled));
        long cutoff=now-retention*86400000L;
        // Alerts are retained independently of the history budget; keep unresolved alerts.
        transaction(()->{
            for(var o:observations)observe(o.id(),o.state(),o.error(),now);
            try(var q=db.prepareStatement("DELETE FROM alerts WHERE closed IS NOT NULL AND closed<?")){q.setLong(1,cutoff);q.executeUpdate();}
            try(var q=db.prepareStatement("DELETE FROM samples WHERE at<?")){q.setLong(1,cutoff);q.executeUpdate();}
            try(var q=db.prepareStatement("DELETE FROM notification_outbox WHERE status IN ('SENT','FAILED','CANCELLED') AND updated<? AND NOT EXISTS (SELECT 1 FROM alerts WHERE alerts.id=notification_outbox.alert_id AND alerts.closed IS NULL)")){q.setLong(1,cutoff);q.executeUpdate();}
        });
        if(Files.getFileStore(file).getUsableSpace()<128L*1024*1024){status="DISK_GUARD";return;}
        if(Math.multiplyExact(pragma("page_count")-pragma("freelist_count"),pragma("page_size"))>=budget){status="CAPACITY_REACHED";return;}
        try{
            transaction(()->{
                try(var q=db.prepareStatement("INSERT OR REPLACE INTO samples(task,at,captured,delivered,pending,delay,active,sampled) VALUES(?,?,?,?,?,?,?,?)")){
                    for(var s:rows){q.setString(1,s.task());q.setLong(2,s.at());q.setObject(3,s.captured());q.setObject(4,s.delivered());q.setObject(5,s.pending());q.setObject(6,s.delay());q.setInt(7,s.active());q.setInt(8,s.sampled());q.executeUpdate();}
                }
                if(Math.multiplyExact(pragma("page_count")-pragma("freelist_count"),pragma("page_size"))>budget)throw new BudgetReached();
            });
        }catch(BudgetReached full){status="CAPACITY_REACHED";return;}
        try(var q=db.createStatement()){q.execute("PRAGMA incremental_vacuum(64)");q.execute("PRAGMA wal_checkpoint(PASSIVE)");}
        status="OK";
    }
    private static final class BudgetReached extends Exception {}
    private static Long nullableLong(ResultSet r,int col)throws SQLException{long v=r.getLong(col);return r.wasNull()?null:v;}
    private static Double nullableDouble(ResultSet r,int col)throws SQLException{double v=r.getDouble(col);return r.wasNull()?null:v;}
    public synchronized History history(String task,int minutes,long now)throws Exception{
        if(!task.isEmpty())ControlStore.id(task);
        if(minutes<5||minutes>129600)throw new IllegalArgumentException("Invalid history range");
        long from=now-Math.min(minutes*60000L,retention*86400000L),period=interval*1000L;
        long bucket=Math.max(period,((now-from+239*period)/(240*period))*period);
        List<Point> points=new ArrayList<>();
        String sql="SELECT (at/?) * ? AS bucket,AVG(CASE WHEN active=sampled THEN captured END),AVG(CASE WHEN active=sampled THEN delivered END),MAX(pending),MAX(delay),MAX(active),MIN(sampled),COUNT(*),MIN(CASE WHEN active=sampled THEN 1 ELSE 0 END) FROM samples WHERE task=? AND at>=? AND at<=? GROUP BY bucket ORDER BY bucket";
        try(var q=db.prepareStatement(sql)){
            q.setLong(1,bucket);q.setLong(2,bucket);q.setString(3,task);q.setLong(4,from);q.setLong(5,now);
            try(var r=q.executeQuery()){while(r.next())points.add(new Point(r.getLong(1),nullableDouble(r,2),nullableDouble(r,3),nullableLong(r,4),nullableLong(r,5),r.getInt(6),r.getInt(7),r.getInt(8),r.getBoolean(9)));}
        }
        return new History(from,now,bucket,interval,retention,status,List.copyOf(points));
    }
    record NotificationJob(long id,String eventId,long alertId,String channelKey,String taskId,String condition,String code,long openedAt,int attempts){}
    public record Notification(long id,String eventId,long alertId,String channel,String taskId,String condition,String code,long openedAt,String status,int attempts,long updatedAt,String error){}
    synchronized void configureNotifications(Set<String> keys)throws Exception{
        notificationChannels=Set.copyOf(keys);
        // A crash during transmission can duplicate delivery; the event ID stays unchanged.
        try(var q=db.prepareStatement("UPDATE notification_outbox SET status='PENDING' WHERE status='SENDING'")){q.executeUpdate();}
        List<Long> cancel=new ArrayList<>();
        try(var q=db.createStatement();var r=q.executeQuery("SELECT id,channel_key FROM notification_outbox WHERE status='PENDING'")){
            while(r.next())if(!keys.contains(r.getString(2)))cancel.add(r.getLong(1));
        }
        for(long id:cancel)finishNotification(id,"CANCELLED","CHANNEL_CHANGED",0);
    }
    synchronized NotificationJob nextNotification(long now)throws Exception{
        try(var q=db.prepareStatement("SELECT id,event_id,alert_id,channel_key,task,condition,code,opened,attempts FROM notification_outbox WHERE status='PENDING' AND next_at<=? ORDER BY next_at,id LIMIT 1")){
            q.setLong(1,now);try(var r=q.executeQuery()){
                return r.next()?new NotificationJob(r.getLong(1),r.getString(2),r.getLong(3),r.getString(4),r.getString(5),r.getString(6),r.getString(7),r.getLong(8),r.getInt(9)):null;
            }
        }
    }
    synchronized void beginNotification(long id)throws Exception{
        try(var q=db.prepareStatement("UPDATE notification_outbox SET status='SENDING',attempts=attempts+1,updated=? WHERE id=? AND status='PENDING'")){
            q.setLong(1,System.currentTimeMillis());q.setLong(2,id);
            if(q.executeUpdate()!=1)throw new IllegalStateException("Notification not pending");
        }
    }
    synchronized void finishNotification(long id,String status,String error,long next)throws Exception{
        try(var q=db.prepareStatement("UPDATE notification_outbox SET status=?,error=?,next_at=?,updated=? WHERE id=?")){
            q.setString(1,status);q.setString(2,error);q.setLong(3,next);q.setLong(4,System.currentTimeMillis());q.setLong(5,id);q.executeUpdate();
        }
    }
    public synchronized Map<String,Long> notificationCounts()throws Exception{
        Map<String,Long> result=new LinkedHashMap<>();
        try(var q=db.createStatement();var r=q.executeQuery("SELECT status,COUNT(*) FROM notification_outbox GROUP BY status")){while(r.next())result.put(r.getString(1),r.getLong(2));}
        return result;
    }
    public synchronized List<Notification> notifications(int limit)throws Exception{
        if(limit<1||limit>1000)throw new IllegalArgumentException("Invalid notification limit");
        List<Notification> result=new ArrayList<>();
        try(var q=db.prepareStatement("SELECT id,event_id,alert_id,channel_key,task,condition,code,opened,status,attempts,updated,error FROM notification_outbox ORDER BY id DESC LIMIT ?")){
            q.setInt(1,limit);try(var r=q.executeQuery()){while(r.next())result.add(new Notification(r.getLong(1),r.getString(2),r.getLong(3),r.getString(4).split(":",2)[0],r.getString(5),r.getString(6),r.getString(7),r.getLong(8),r.getString(9),r.getInt(10),r.getLong(11),r.getString(12)));}
        }return List.copyOf(result);
    }
    @Override public synchronized void close()throws Exception{db.close();}
}
