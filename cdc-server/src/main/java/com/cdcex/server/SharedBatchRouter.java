package com.cdcex.server;

import com.cdcex.core.*;
import com.cdcex.storage.SqliteJournal;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.BooleanSupplier;

/** The return boundary is the source acknowledgement barrier. Each lane commits independently. */
final class SharedBatchRouter {
    record Member(String database,SqliteJournal journal,BooleanSupplier blocked){}
    static void route(Map<String,Member> members,List<ChangeEvent> batch,BooleanSupplier stopping)throws Exception{
        Map<Member,List<ChangeEvent>> routes=new LinkedHashMap<>();long bytes=0;
        for(ChangeEvent event:batch){
            Member member=members.get(event.table());
            if(member==null||!member.database().equals(event.database())||
                !Set.of(ChangeEvent.Operation.SNAPSHOT,ChangeEvent.Operation.INSERT,ChangeEvent.Operation.UPDATE,ChangeEvent.Operation.DELETE).contains(event.operation()))
                throw new IllegalStateException("Unexpected shared capture event");
            long size=EventCodec.json(event).getBytes(StandardCharsets.UTF_8).length;
            if(size>8L*1024*1024||(bytes+=size)>64L*1024*1024)throw new IllegalStateException("Shared capture batch byte limit exceeded");
            routes.computeIfAbsent(member,key->new ArrayList<>()).add(event);
        }
        for(var route:routes.entrySet()){
            Member member=route.getKey();
            while(true){
                try{member.journal().append(route.getValue());break;}
                catch(SqliteJournal.CapacityException full){
                    if(stopping.getAsBoolean()||member.blocked().getAsBoolean()||member.journal().stats().pending()==0)throw full;
                    Thread.sleep(250);
                }
            }
        }
        if(!stopping.getAsBoolean()&&members.values().stream().allMatch(member->member.blocked().getAsBoolean()))
            throw new IllegalStateException("All shared delivery members blocked");
    }
}
