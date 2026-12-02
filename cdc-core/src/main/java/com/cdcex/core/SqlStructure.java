package com.cdcex.core;

import java.util.*;

/** Restricted physical SQL metadata, not arbitrary SQL. Existing journal fingerprints are unchanged. */
public final class SqlStructure {
    private SqlStructure(){}
    public record Column(String name,String type,boolean nullable,String collation){
        public Column {Objects.requireNonNull(name);Objects.requireNonNull(type);}
    }
    public record Shape(List<Column> columns,List<String> keys){
        public Shape {
            columns=List.copyOf(columns);keys=List.copyOf(keys);
            if(columns.isEmpty()||keys.isEmpty())throw new IllegalArgumentException("A nonempty schema and primary key are required");
            Set<String> names=new HashSet<>();
            for(Column c:columns)if(!names.add(c.name()))throw new IllegalArgumentException("Duplicate field");
            if(new HashSet<>(keys).size()!=keys.size()||!names.containsAll(keys))throw new IllegalArgumentException("Invalid primary key");
            for(Column c:columns)if(keys.contains(c.name())&&c.nullable())throw new IllegalArgumentException("Nullable primary key");
        }
    }
    /** Scope identifies the physical database/schema, even when the named table is missing. */
    public record Catalog(String scopeIdentity,String namespace,String table,String tableIdentity,Shape shape){
        public Catalog{
            Objects.requireNonNull(scopeIdentity);Objects.requireNonNull(namespace);Objects.requireNonNull(table);
            if((tableIdentity==null)!=(shape==null))throw new IllegalArgumentException("Incomplete catalog result");
        }
        public boolean exists(){return shape!=null;}
    }
    public static boolean supported(String type){return Set.of("MYSQL","MARIADB","POSTGRESQL").contains(type);}
    public static boolean mysql(String type){return Set.of("MYSQL","MARIADB").contains(type);}
    public static String quote(String type,String name){
        if(name==null||!name.matches(mysql(type)?"[A-Za-z0-9_]{1,64}":"[A-Za-z_][A-Za-z0-9_]{0,62}"))throw new IllegalArgumentException("Unsupported SQL identifier");
        return mysql(type)?"\u0060"+name+"\u0060":"\""+name+"\"";
    }
    private static boolean mysqlType(String t){
        return t.matches("tinyint|smallint|mediumint|int|bigint|decimal\\([0-9]+,[0-9]+\\)|varchar\\([0-9]+\\)|char\\([0-9]+\\)|tinytext|text|mediumtext|longtext");
    }
    private static boolean pgType(String t){
        return t.matches("smallint|integer|bigint|boolean|text|character varying(?:\\([0-9]+\\))?|character\\([0-9]+\\)|numeric\\([0-9]+,[0-9]+\\)|date|time(?:\\([0-6]\\))? without time zone|timestamp(?:\\([0-6]\\))? (?:with|without) time zone|bytea|jsonb?|uuid");
    }
    public static boolean textType(String t){return t.contains("char")||Set.of("tinytext","text","mediumtext","longtext").contains(t);}
    public static String createSql(String type,String namespace,String table,Shape desired){
        if(!supported(type))throw new IllegalArgumentException("Automatic table creation is not supported");
        List<String> columns=new ArrayList<>();
        Set<String> normalized=new HashSet<>();
        for(Column c:desired.columns()){
            String name=quote(type,c.name()),t=c.type();
            if(!normalized.add(mysql(type)?c.name().toLowerCase(Locale.ROOT):c.name()))throw new IllegalArgumentException("Conflicting destination field names");
            if(!(mysql(type)?mysqlType(t):pgType(t)))throw new IllegalArgumentException("Unsupported destination column type");
            String collation="";
            if(mysql(type)){
                if(textType(t)){
                    if(!"utf8mb4_bin".equals(c.collation()))throw new IllegalArgumentException("Only reviewed binary UTF8 text collation is supported for creation");
                    collation=" CHARACTER SET utf8mb4 COLLATE utf8mb4_bin";
                }else if(c.collation()!=null)throw new IllegalArgumentException("Unexpected column collation");
            }else if(c.collation()!=null){
                if(!Set.of("default","C","POSIX").contains(c.collation()))throw new IllegalArgumentException("Custom PostgreSQL collations require manual creation");
                if(!"default".equals(c.collation()))collation=" COLLATE "+quote(type,c.collation());
            }
            columns.add("  "+name+" "+t+collation+(c.nullable()?" NULL":" NOT NULL"));
        }
        columns.add("  PRIMARY KEY ("+String.join(", ",desired.keys().stream().map(k->quote(type,k)).toList())+")");
        return "CREATE TABLE "+quote(type,namespace)+"."+quote(type,table)+" (\n"+String.join(",\n",columns)+"\n)"+(mysql(type)?" ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin":"");
    }
}
