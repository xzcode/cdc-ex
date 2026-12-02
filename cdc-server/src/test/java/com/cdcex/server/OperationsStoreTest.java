package com.cdcex.server;

import com.cdcex.runtime.TaskRuntime;
import com.cdcex.storage.SqliteJournal;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import java.nio.file.Path;
import java.sql.SQLException;
import java.net.ConnectException;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class OperationsStoreTest {
    @TempDir Path directory;
    @Test void historyAndAlertsSurviveReopenAndPartialSamplesStayUnknown()throws Exception{
        long at=System.currentTimeMillis()-10000;
        try(var ops=new OperationsStore(directory,5,1,16)){
            assertFalse(ops.policy("task").enabled());
            ops.policy("task",new OperationsStore.Policy(true,2,5));
            var health=TaskRuntime.Health.retained(new SqliteJournal.Stats(100,10,1024,90));
            ops.sample(List.of(new OperationsStore.Observation("task","CAPTURING",null,true,"first",health)),at,1_000_000_000L);
            assertFalse(ops.history("task",5,at).points().getFirst().complete());
            var next=TaskRuntime.Health.retained(new SqliteJournal.Stats(150,20,2048,130));
            ops.sample(List.of(new OperationsStore.Observation("task","CAPTURING",null,true,"first",next)),at+5000,6_000_000_000L);
            var latest=ops.history("task",5,at+5000).points().getLast();
            assertEquals(10.0,latest.capturedPerSecond(),0.00001);assertEquals(8.0,latest.deliveredPerSecond(),0.00001);
            ops.terminal("task","BLOCKED","OPERATION_FAILED: private details must not be copied");
            var alert=ops.alerts(true,10).items().getFirst();
            ops.acknowledge(alert.id());ops.terminal("task","BLOCKED","OPERATION_FAILED");
            assertEquals(1,ops.alerts(true,10).total());assertNotNull(ops.alerts(true,10).items().getFirst().acknowledgedAt());
        }
        try(var ops=new OperationsStore(directory,5,1,16)){
            assertTrue(ops.policy("task").enabled());assertEquals(2,ops.history("task",5,System.currentTimeMillis()).points().size());
            var alert=ops.alerts(true,10).items().getFirst();assertNotNull(alert.acknowledgedAt());assertEquals("OPERATION_FAILED",alert.code());
            ops.terminal("task","CAPTURING",null);assertEquals(0,ops.alerts(true,10).total());assertNotNull(ops.alerts(false,10).items().getFirst().closedAt());
        }
    }
    @Test void recoveryRequiresTypedNetworkCauseAndRejectsSafetyFailures(){
        assertTrue(RecoveryEligibility.transientNetwork(new SQLException("link down","08S01",new ConnectException())));
        assertFalse(RecoveryEligibility.transientNetwork(new SQLException("access denied","28000")));
        assertFalse(RecoveryEligibility.transientNetwork(new IllegalArgumentException("Invalid mapping",new ConnectException())));
        assertFalse(RecoveryEligibility.transientNetwork(new IllegalStateException("Saved source offset expired",new ConnectException())));
        assertFalse(RecoveryEligibility.transientNetwork(new java.io.IOException("unknown error")));
    }
}
