package com.cdcex.server;

import com.cdcex.core.*;
import com.cdcex.runtime.*;
import java.util.*;

/** An immutable, reviewable plan derived exclusively from the inspected catalogs. */
record StructurePlan(String taskId,String revision,String status,boolean canCreate,String sourceType,String targetType,
                     String namespace,String table,String sql,SqlStructure.Shape desired,SqlStructure.Shape actual,
                     List<Difference> differences,List<String> warnings) {
    record Difference(String field,String kind,String expected,String actual){}
    record Prepared(StructurePlan plan,SqlStructure.Catalog target){}

    static Prepared build(TaskSpec spec,String definitionRevision,SqlStructure.Catalog source,SqlStructure.Catalog target,boolean allowCreate){
        if(!source.exists())throw new IllegalStateException("Source table does not exist");
        String from=spec.source().type(),to=spec.sink().type();
        if(!SqlStructure.supported(from)||!SqlStructure.supported(to)||SqlStructure.mysql(from)!=SqlStructure.mysql(to))
            throw new IllegalArgumentException("Automatic SQL structure plans require compatible SQL connector families");
        if(target.exists()&&Objects.equals(source.tableIdentity(),target.tableIdentity()))throw new IllegalArgumentException("Source and destination are the same resource");
        MappingSpec mapping=spec.mapping();
        if(!mapping.conversions().isEmpty())throw new IllegalArgumentException("Explicit value conversions require a manually reviewed target schema");
        Set<String> sourceNames=new HashSet<>();source.shape().columns().forEach(c->sourceNames.add(c.name()));
        if(!sourceNames.containsAll(mapping.rename().keySet())||!sourceNames.containsAll(mapping.exclude()))throw new IllegalArgumentException("Mapping references absent source fields");
        List<String> warnings=new ArrayList<>();
        warnings.add("REPLICATION_SCHEMA_ONLY");
        List<SqlStructure.Column> columns=new ArrayList<>();
        for(var column:source.shape().columns()){
            if(mapping.exclude().contains(column.name())){
                if(source.shape().keys().contains(column.name()))throw new IllegalArgumentException("Primary key fields cannot be excluded");
                continue;
            }
            String collation=column.collation();
            if(SqlStructure.mysql(to)&&SqlStructure.textType(column.type())){
                if(!"utf8mb4_bin".equals(collation)&&!warnings.contains("TEXT_COLLATION_NORMALIZED"))warnings.add("TEXT_COLLATION_NORMALIZED");
                collation="utf8mb4_bin";
            }
            columns.add(new SqlStructure.Column(mapping.targetField(column.name()),column.type(),column.nullable(),collation));
        }
        var desired=new SqlStructure.Shape(columns,source.shape().keys().stream().map(mapping::targetField).toList());
        String sql=SqlStructure.createSql(to,target.namespace(),target.table(),desired);
        List<Difference> diff=new ArrayList<>();
        var actual=target.shape();
        if(actual!=null){
            Map<String,SqlStructure.Column> existing=new LinkedHashMap<>();actual.columns().forEach(c->existing.put(c.name(),c));
            for(var expected:desired.columns()){
                var present=existing.remove(expected.name());
                if(present==null)diff.add(new Difference(expected.name(),"MISSING_FIELD",describe(expected),null));
                else if(!expected.equals(present))diff.add(new Difference(expected.name(),"FIELD_CHANGED",describe(expected),describe(present)));
            }
            existing.forEach((name,column)->diff.add(new Difference(name,"EXTRA_FIELD",null,describe(column))));
            if(!desired.keys().equals(actual.keys()))diff.add(new Difference("PRIMARY KEY","KEY_CHANGED",String.join(", ",desired.keys()),String.join(", ",actual.keys())));
            if(diff.isEmpty()&&!desired.columns().equals(actual.columns()))diff.add(new Difference("","COLUMN_ORDER",String.join(", ",desired.columns().stream().map(SqlStructure.Column::name).toList()),String.join(", ",actual.columns().stream().map(SqlStructure.Column::name).toList())));
        }
        String status=!target.exists()?"MISSING":diff.isEmpty()?"MATCHED":"DIFFERENT";
        if(!allowCreate)warnings.add("GENERATION_OR_CONNECTION_LOCKED");
        String rev=EventCodec.digest(List.of("ex-cdc-structure-v1",spec.id(),definitionRevision,from,to,source,target,desired));
        return new Prepared(new StructurePlan(spec.id(),rev,status,!target.exists()&&allowCreate,from,to,target.namespace(),target.table(),sql,desired,actual,List.copyOf(diff),List.copyOf(warnings)),target);
    }
    private static String describe(SqlStructure.Column c){return c.type()+(c.nullable()?" NULL":" NOT NULL")+(c.collation()==null?"":" / "+c.collation());}
}
