package com.cdcex.server;

import com.cdcex.core.Endpoint;
import com.cdcex.runtime.TaskSpec;
import java.util.*;

/** A new, fixed-membership recovery namespace. No reuse of individual task offsets. */
public record SharedCaptureSpec(String id,List<TaskSpec> members){
    public SharedCaptureSpec{
        if(id==null||!id.matches("[A-Za-z0-9_-]{1,48}"))throw new IllegalArgumentException("Invalid shared capture ID");
        members=List.copyOf(members);
        if(members.size()<2)throw new IllegalArgumentException("A shared capture group requires multiple member tasks");
        members=members.stream().sorted(Comparator.comparing(TaskSpec::id)).toList();
        var first=members.getFirst();var common=sourceOptions(first.source());
        if(!Set.of("MYSQL","MARIADB").contains(first.source().type())||!Set.of("initial","no_data").contains(first.snapshotMode()))throw new IllegalArgumentException("Shared capture currently requires MySQL or MariaDB native capture");
        Set<String> ids=new HashSet<>(),tables=new HashSet<>();
        for(var task:members){
            if(!ids.add(task.id())||!tables.add(task.source().require("table")))throw new IllegalArgumentException("Duplicate shared member ID or source table");
            if(!task.source().type().equals(first.source().type())||!common.equals(sourceOptions(task.source()))||!task.snapshotMode().equals(first.snapshotMode()))throw new IllegalArgumentException("Shared members require the same source settings, replication ID and snapshot mode");
            if(!Set.of("MYSQL","MARIADB").contains(task.sink().type()))throw new IllegalArgumentException("Shared capture currently supports MySQL/MariaDB targets only");
        }
    }
    private static Map<String,String> sourceOptions(Endpoint endpoint){
        Map<String,String> options=new TreeMap<>(endpoint.options());options.remove("table");return options;
    }
    @Override public String toString(){return "SharedCaptureSpec[id="+id+", members="+members.size()+", configuration=redacted]";}
}
