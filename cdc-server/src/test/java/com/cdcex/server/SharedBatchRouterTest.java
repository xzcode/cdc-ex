package com.cdcex.server;

import com.cdcex.core.ChangeEvent;
import com.cdcex.storage.SqliteJournal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class SharedBatchRouterTest {
    @TempDir Path dir;
    private ChangeEvent event(String id,String table,int key){
        return new ChangeEvent(id,"src",table,ChangeEvent.Operation.INSERT,"position-"+id,Map.of("id",key),null,Map.of("id",key),0);
    }
    private Map<String,SharedBatchRouter.Member> routes(SqliteJournal a,SqliteJournal b,boolean blocked){
        return Map.of("a",new SharedBatchRouter.Member("src",a,()->false),"b",new SharedBatchRouter.Member("src",b,()->blocked));
    }
    @Test void partialDurableRoutingRejectsSourceAckAndReplayDeduplicatesCompactedLane()throws Exception{
        var batch=List.of(event("a1","a",1),event("b2","b",2));
        try(var a=new SqliteJournal(dir.resolve("a.db"),1048576,10);var b=new SqliteJournal(dir.resolve("b.db"),1048576,1)){
            b.append(List.of(event("b1","b",1)));
            assertThrows(SqliteJournal.CapacityException.class,()->SharedBatchRouter.route(routes(a,b,true),batch,()->false));
            assertEquals(1,a.stats().total());assertEquals(1,b.stats().total());
            a.acknowledge(a.next(10));a.compact();
        }
        // Native offset was not acknowledged. Reopen both journals and replay the whole original batch.
        try(var a=new SqliteJournal(dir.resolve("a.db"),1048576,10);var b=new SqliteJournal(dir.resolve("b.db"),1048576,10)){
            SharedBatchRouter.route(routes(a,b,false),batch,()->false);
            assertEquals(1,a.stats().total());assertEquals(0,a.stats().pending());assertEquals(2,b.stats().total());
            assertEquals(List.of("b1","b2"),b.next(10).stream().map(e->e.event().id()).toList());
        }
    }
    @Test void rejectUnknownResourcesBeforeAnyAppend()throws Exception{
        try(var a=new SqliteJournal(dir.resolve("a.db"),1048576,10);var b=new SqliteJournal(dir.resolve("b.db"),1048576,10)){
            assertThrows(IllegalStateException.class,()->SharedBatchRouter.route(routes(a,b,false),List.of(event("a1","a",1),event("unknown","c",1)),()->false));
            assertEquals(0,a.stats().total());assertEquals(0,b.stats().total());
        }
    }
}
