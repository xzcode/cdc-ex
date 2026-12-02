package com.cdcex.postgresql;

import com.cdcex.core.*;
import java.sql.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.stream.Collectors;

/** Single-table PostgreSQL native pgoutput source and transactional keyed sink. */
public final class PostgresProvider implements ConnectorProvider {
    @Override public String type(){return "POSTGRESQL";}
    @Override public Map<String,Object> capabilities(){return Map.of("sourceModes",List.of("initial","no_data"),"sinkModes",List.of("upsert"),"nativeCdc",true,"keyRequired",true,"snapshot",true,"types",List.of("signed integers","fixed numeric","boolean","text","date/time/timestamp","uuid","json/jsonb","bytea"),"limits",List.of("one permanent table per task","replica identity FULL","pre-created slot/publication","no automatic DDL","no arrays/domains/floats"));}
    @Override public List<String> resourcePage(Endpoint endpoint,String query,String after,int limit)throws Exception{
        var options=new LinkedHashMap<>(endpoint.options());options.put("table","cdc_ex_discovery");var cfg=new PostgresConfig(new Endpoint(endpoint.type(),options));
        List<String> result=new ArrayList<>();
        try(Connection c=cfg.connect();var s=c.prepareStatement("SELECT table_name FROM information_schema.tables WHERE table_schema=? AND table_type='BASE TABLE' AND strpos(table_name::text,?)>0 AND table_name ~ '^[A-Za-z_][A-Za-z0-9_]{0,62}$' AND table_name::text COLLATE \"C\" > ? ORDER BY table_name::text COLLATE \"C\" LIMIT ?")){
            s.setString(1,cfg.schema());s.setString(2,query);s.setString(3,after);s.setInt(4,limit);
            try(var r=s.executeQuery()){while(r.next())result.add(r.getString(1));}
        }return result;
    }
    private SqlStructure.Catalog structure(Connection c,PostgresConfig cfg,Role role)throws Exception{
        String system=PostgresSchema.one(c,"SELECT system_identifier::text FROM pg_control_system()");
        String database=PostgresSchema.one(c,"SELECT oid::text FROM pg_database WHERE datname=current_database()");
        long namespace;
        try(var q=c.prepareStatement("SELECT oid FROM pg_namespace WHERE nspname=?")){
            q.setString(1,cfg.schema());try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Target schema must already exist");namespace=r.getLong(1);}
        }
        String scope=EventCodec.digest(List.of(system,database,namespace));
        boolean exists;
        try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM pg_class WHERE relnamespace=? AND relname=?)")){
            q.setLong(1,namespace);q.setString(2,cfg.table());try(var r=q.executeQuery()){r.next();exists=r.getBoolean(1);}
        }
        if(!exists)return new SqlStructure.Catalog(scope,cfg.schema(),cfg.table(),null,null);
        var schema=role==Role.SINK?PostgresSchema.read(c,cfg,true):PostgresSchema.readForComparison(c,cfg);
        var columns=schema.columns().stream().map(col->new SqlStructure.Column(col.name(),col.type(),col.nullable(),col.collation())).toList();
        return new SqlStructure.Catalog(scope,cfg.schema(),cfg.table(),schema.identity(),new SqlStructure.Shape(columns,schema.keys()));
    }
    @Override public SqlStructure.Catalog sqlStructure(Endpoint endpoint,Role role)throws Exception{
        var cfg=new PostgresConfig(endpoint);try(Connection c=cfg.connect()){return structure(c,cfg,role);}
    }
    @Override public SqlStructure.Catalog createSqlTable(Endpoint endpoint,SqlStructure.Catalog expected,SqlStructure.Shape shape)throws Exception{
        var cfg=new PostgresConfig(endpoint);
        try(Connection c=cfg.connect()){
            c.setAutoCommit(false);
            try{
                var actual=structure(c,cfg,Role.SINK);
                if(actual.exists()||!actual.equals(expected))throw new IllegalStateException("Target schema changed; review a fresh structure plan");
                try(var statement=c.createStatement()){statement.executeUpdate(SqlStructure.createSql(type(),actual.namespace(),actual.table(),shape));}
                var result=structure(c,cfg,Role.SINK);
                if(!shape.equals(result.shape()))throw new IllegalStateException("Created target schema requires review");
                c.commit();return result;
            }catch(Exception failure){try{c.rollback();}catch(SQLException ignored){}throw failure;}
        }
    }
    @Override public Inspection inspect(Endpoint endpoint,Role role) throws Exception {
        PostgresConfig cfg=new PostgresConfig(endpoint);
        try(Connection c=cfg.connect()) {
            var schema=PostgresSchema.read(c,cfg,role==Role.SINK);
            if(role==Role.SOURCE)PostgresSchema.sourcePreflight(c,cfg,schema,true);
            var inspection=schema.inspection();Map<String,Object> details=new LinkedHashMap<>(inspection.details());
            if(role==Role.SINK)details.put("empty","t".equals(PostgresSchema.one(c,"SELECT NOT EXISTS (SELECT 1 FROM "+cfg.qualified()+" LIMIT 1)")));
            return new Inspection(inspection.identity(),inspection.fields(),inspection.keyFields(),details);
        }
    }
    @Override public SourceConnector openSource(Endpoint endpoint,SourceContext context) throws Exception {return new PostgresSource(new PostgresConfig(endpoint),context);}
    @Override public SinkConnector openSink(Endpoint endpoint,SinkContext context) throws Exception {return new PostgresSink(new PostgresConfig(endpoint));}
    @Override public List<Map<String,Object>> readRows(Endpoint endpoint,int limit) throws Exception {
        if(limit<1||limit>100001)throw new IllegalArgumentException("Invalid comparison row limit");
        PostgresConfig cfg=new PostgresConfig(endpoint);
        try(Connection c=cfg.connect()) {
            var schema=PostgresSchema.readForComparison(c,cfg);
            c.setReadOnly(true);c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);c.setAutoCommit(false);
            String names=schema.columns().stream().map(v->PostgresConfig.quote(v.name())).collect(Collectors.joining(","));
            String order=schema.keys().stream().map(PostgresConfig::quote).collect(Collectors.joining(","));
            List<Map<String,Object>> rows=new ArrayList<>();
            try(var q=c.prepareStatement("SELECT "+names+" FROM "+cfg.qualified()+" ORDER BY "+order+" LIMIT ?")) {
                q.setInt(1,limit);q.setFetchSize(32);long bytes=0;
                try(var r=q.executeQuery()) {while(r.next()) {
                    Map<String,Object> row=new LinkedHashMap<>();
                    for(int i=0;i<schema.columns().size();i++){var col=schema.columns().get(i);row.put(col.name(),PostgresValues.fromJdbc(r,i+1,col.type()));}
                    bytes+=EventCodec.json(row).getBytes(StandardCharsets.UTF_8).length;
                    if(bytes>32L*1024*1024)throw new IllegalStateException("Comparison exceeds 32 MiB payload budget");
                    rows.add(row);
                }}
            }
            return rows;
        }
    }
}
