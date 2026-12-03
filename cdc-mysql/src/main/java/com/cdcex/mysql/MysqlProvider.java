package com.cdcex.mysql;

import com.cdcex.core.*;
import com.cdcex.debezium.AtomicOffsetStore;
import java.nio.file.*;
import java.sql.*;
import java.util.*;

/** SQL endpoint adapter used by the task supervisor and the command-line runner. */
public class MysqlProvider implements ConnectorProvider {
    protected final MysqlTaskConfig.Dialect dialect;
    public MysqlProvider(){this(MysqlTaskConfig.Dialect.MYSQL);}
    protected MysqlProvider(MysqlTaskConfig.Dialect dialect){this.dialect=dialect;}
    @Override public String type(){return dialect.name();}
    @Override public Map<String,Object> capabilities(){return Map.of(
        "sourceModes",List.of("initial","no_data"),"sink",true,"comparison",true,
        "operations",List.of("SNAPSHOT","INSERT","UPDATE","DELETE"),
        "types",List.of("signed integers","fixed decimal","text"),
        "limits",List.of("one table per task","primary key required","incompatible DDL blocks","interrupted snapshots require a new reconciled generation"));}
    protected MysqlTaskConfig.Endpoint sql(Endpoint e){
        if(!type().equals(e.type()))throw new IllegalArgumentException("Wrong connector type");
        return new MysqlTaskConfig.Endpoint(e.require("host"),e.integer("port",3306),e.require("user"),e.options().getOrDefault("password",""),
            e.require("database"),e.require("table"),e.option("sslMode","VERIFY_IDENTITY").toUpperCase(Locale.ROOT),dialect);
    }
    private long serverId(Endpoint e){
        long id=Long.parseLong(e.require("replicationServerId"));
        if(id<1||id>4294967295L)throw new IllegalArgumentException("Invalid replicationServerId");return id;
    }
    @Override public List<String> resourcePage(Endpoint endpoint,String query,String after,int limit)throws Exception{
        var options=new LinkedHashMap<>(endpoint.options());options.put("table","cdc_ex_discovery");
        var e=sql(new Endpoint(endpoint.type(),options));List<String> result=new ArrayList<>();
        try(Connection c=MysqlSchema.connect(e);PreparedStatement s=c.prepareStatement("SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' AND ENGINE='InnoDB' AND LOCATE(?,TABLE_NAME)>0 AND TABLE_NAME REGEXP '^[A-Za-z0-9_]{1,64}$' AND CAST(TABLE_NAME AS BINARY)>CAST(? AS BINARY) ORDER BY CAST(TABLE_NAME AS BINARY) LIMIT ?")){
            s.setString(1,e.database());s.setString(2,query);s.setString(3,after);s.setInt(4,limit);
            try(ResultSet r=s.executeQuery()){while(r.next())result.add(r.getString(1));}
        }return result;
    }
    private SqlStructure.Catalog structure(Connection c,MysqlTaskConfig.Endpoint e,Role role)throws Exception{
        String server=MysqlSchema.identity(c,e);
        String database=MysqlSchema.variable(c,"SELECT DATABASE()");
        if(!e.database().equalsIgnoreCase(database))throw new IllegalStateException("Unexpected destination database");
        String scope=EventCodec.digest(List.of(server,database));
        boolean exists;
        try(var q=c.prepareStatement("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_NAME=?")){
            q.setString(1,e.database());q.setString(2,e.table());try(var r=q.executeQuery()){r.next();exists=r.getLong(1)>0;}
        }
        if(!exists)return new SqlStructure.Catalog(scope,e.database(),e.table(),null,null);
        var schema=MysqlSchema.read(c,e,role==Role.SINK);
        var columns=schema.columns().stream().map(col->new SqlStructure.Column(col.name(),col.type(),col.nullable(),col.collation())).toList();
        return new SqlStructure.Catalog(scope,e.database(),e.table(),schema.uuid(),new SqlStructure.Shape(columns,schema.keys()));
    }
    @Override public SqlStructure.Catalog sqlStructure(Endpoint endpoint,Role role)throws Exception{
        var e=sql(endpoint);try(Connection c=MysqlSchema.connect(e)){return structure(c,e,role);}
    }
    @Override public SqlStructure.Catalog createSqlTable(Endpoint endpoint,SqlStructure.Catalog expected,SqlStructure.Shape shape)throws Exception{
        var e=sql(endpoint);
        try(Connection c=MysqlSchema.connect(e)){
            var actual=structure(c,e,Role.SINK);
            if(actual.exists()||!actual.equals(expected))throw new IllegalStateException("Target schema changed; review a fresh structure plan");
            String ddl=SqlStructure.createSql(type(),actual.namespace(),actual.table(),shape);
            // Deliberately no IF NOT EXISTS: a concurrent creator must produce a conflict.
            try(var statement=c.createStatement()){statement.executeUpdate(ddl);}
            var result=structure(c,e,Role.SINK);
            if(!shape.equals(result.shape()))throw new IllegalStateException("Created target schema requires review");
            return result;
        }
    }
    @Override public Inspection inspect(Endpoint endpoint,Role role) throws Exception {
        var e=sql(endpoint);
        try(Connection c=MysqlSchema.connect(e)){
            if(role==Role.SOURCE){
                if(!MysqlSchema.enabled(MysqlSchema.variable(c,"SELECT @@log_bin"))||!"ROW".equalsIgnoreCase(MysqlSchema.variable(c,"SELECT @@binlog_format"))||!"FULL".equalsIgnoreCase(MysqlSchema.variable(c,"SELECT @@binlog_row_image")))
                    throw new IllegalArgumentException("Source requires log_bin=ON, binlog_format=ROW, binlog_row_image=FULL");
                if(serverId(endpoint)==Long.parseLong(MysqlSchema.variable(c,"SELECT @@server_id")))throw new IllegalArgumentException("Replication client ID conflicts with server ID");
                if(dialect==MysqlTaskConfig.Dialect.MARIADB){
                    if(MysqlSchema.enabled(MysqlSchema.variable(c,"SELECT @@log_bin_compress")))throw new IllegalArgumentException("Compressed MariaDB binlog is not supported");
                    if(!MysqlSchema.enabled(MysqlSchema.variable(c,"SELECT @@binlog_legacy_event_pos")))throw new IllegalArgumentException("MariaDB binlog_legacy_event_pos must be ON");
                }
            }
            var schema=MysqlSchema.read(c,e,role==Role.SINK);
            Map<String,String> fields=new LinkedHashMap<>();schema.columns().forEach(col->fields.put(col.name(),col.type()));
            return new Inspection(schema.uuid(),fields,schema.keys(),Map.of(
                "version",MysqlSchema.variable(c,"SELECT VERSION()"),"empty","0".equals(MysqlSchema.variable(c,"SELECT EXISTS(SELECT 1 FROM "+e.qualified()+" LIMIT 1)")),
                "schema",EventCodec.digest(schema),"namespace",e.database()+"."+e.table(),"serverIdentity",MysqlSchema.identity(c,e)));
        }
    }
    protected SourceConnector capture(MysqlTaskConfig cfg,String taskId){return new MysqlSource(cfg,taskId);}
    protected SourceConnector sharedCapture(MysqlTaskConfig cfg,String groupId,List<String> tables){return new MysqlSource(cfg,groupId,tables);}
    /** Fixed membership, one native offset stream. All member schemas are pinned before any capture. */
    public SourceConnector openSharedSource(List<Endpoint> endpoints,SourceContext context,Map<String,Inspection> expected)throws Exception{
        if(endpoints.size()<2)throw new IllegalArgumentException("Shared capture requires multiple tables");
        Endpoint first=endpoints.getFirst();var e=sql(first);
        Map<String,String> common=new TreeMap<>(first.options());common.remove("table");
        Map<String,Inspection> pinned=new LinkedHashMap<>();
        for(Endpoint endpoint:endpoints){
            Map<String,String> options=new TreeMap<>(endpoint.options());options.remove("table");
            if(!first.type().equals(endpoint.type())||!common.equals(options))throw new IllegalArgumentException("Shared capture members must use identical source configuration except table");
            String table=sql(endpoint).table();
            Inspection observed=inspect(endpoint,Role.SOURCE),before=expected.get(table);
            if(before==null||!before.identity().equals(observed.identity())||!before.details().get("schema").equals(observed.details().get("schema")))throw new IllegalStateException("Shared source schema changed during opening");
            if(pinned.putIfAbsent(table,observed)!=null)throw new IllegalArgumentException("Duplicate capture table");
        }
        if(!context.fresh()){
            Path offsets=context.directory().resolve("offsets.dat"),history=context.directory().resolve("schema-history.dat");
            if(!Files.isRegularFile(offsets,LinkOption.NOFOLLOW_LINKS)||!Files.isRegularFile(history,LinkOption.NOFOLLOW_LINKS)||Files.size(history)==0)throw new IllegalStateException("Missing shared binlog recovery state");
            AtomicOffsetStore.readOffsets(offsets);
            if("initial".equals(context.snapshotMode())&&!AtomicOffsetStore.snapshotComplete(offsets))throw new IllegalStateException("Interrupted shared snapshot; reconcile a new generation");
        }
        var delegate=sharedCapture(new MysqlTaskConfig(e,e,serverId(first),context.directory(),context.snapshotMode(),1,1),context.taskId(),List.copyOf(pinned.keySet()));
        return new SourceConnector(){
            public void run(DurableReceiver receiver)throws Exception{delegate.run(batch->{
                for(Endpoint endpoint:endpoints){
                    Inspection old=pinned.get(endpoint.require("table")),current=inspect(endpoint,Role.SOURCE);
                    if(!old.identity().equals(current.identity())||!old.details().get("schema").equals(current.details().get("schema")))throw new IllegalStateException("Shared source identity or schema changed");
                }
                receiver.accept(batch);
            });}
            public void close()throws Exception{delegate.close();}
        };
    }
    @Override public SourceConnector openSource(Endpoint endpoint,SourceContext context) throws Exception {
        var e=sql(endpoint);
        if(!context.fresh()){
            Path offsets=context.directory().resolve("offsets.dat"),history=context.directory().resolve("schema-history.dat");
            if(!Files.isRegularFile(offsets)||!Files.isRegularFile(history)||Files.size(history)==0)throw new IllegalStateException("Missing binlog recovery state; explicit recovery is required");
            AtomicOffsetStore.readOffsets(offsets);
            if("initial".equals(context.snapshotMode())&&!AtomicOffsetStore.snapshotComplete(offsets))throw new IllegalStateException("Interrupted snapshot; reconcile in a new task generation");
        }
        Inspection pinned=inspect(endpoint,Role.SOURCE);
        SourceConnector delegate=capture(new MysqlTaskConfig(e,e,serverId(endpoint),context.directory(),context.snapshotMode(),1,1),context.taskId());
        return new SourceConnector(){
            public void run(DurableReceiver receiver)throws Exception{delegate.run(batch->{
                Inspection current=inspect(endpoint,Role.SOURCE);
                if(!pinned.identity().equals(current.identity())||!pinned.details().get("schema").equals(current.details().get("schema")))throw new IllegalStateException("Source identity or schema changed");
                receiver.accept(batch);
            });}
            public void close()throws Exception{delegate.close();}
        };
    }
    @Override public SinkConnector openSink(Endpoint endpoint,SinkContext context) throws Exception {
        var e=sql(endpoint);
        try(Connection c=MysqlSchema.connect(e)){
            // The mapping stage has already replaced the source namespace with the target namespace.
            return new MysqlSink(new MysqlTaskConfig(e,e,1,context.directory(),"no_data",1,1),MysqlSchema.read(c,e,true));
        }
    }
    @Override public List<Map<String,Object>> readRows(Endpoint endpoint,int limit)throws Exception{
        if(limit<1||limit>100001)throw new IllegalArgumentException("Invalid comparison limit");
        var e=sql(endpoint);List<Map<String,Object>> rows=new ArrayList<>();
        try(Connection c=MysqlSchema.connect(e)){
            var schema=MysqlSchema.read(c,e,false);c.setReadOnly(true);c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);c.setAutoCommit(false);
            try(PreparedStatement s=c.prepareStatement("SELECT * FROM "+e.qualified()+" ORDER BY "+String.join(",",schema.keys().stream().map(MysqlTaskConfig::quote).toList())+" LIMIT ?")){
                s.setInt(1,limit);
                long bytes=0;try(ResultSet r=s.executeQuery()){while(r.next()){Map<String,Object> row=new LinkedHashMap<>();for(var col:schema.columns())row.put(col.name(),r.getObject(col.name()));bytes+=EventCodec.json(row).getBytes(java.nio.charset.StandardCharsets.UTF_8).length;if(bytes>32L*1024*1024)throw new IllegalStateException("Comparison byte limit exceeded");rows.add(row);}}
            }finally{c.rollback();}
        }return rows;
    }
}
