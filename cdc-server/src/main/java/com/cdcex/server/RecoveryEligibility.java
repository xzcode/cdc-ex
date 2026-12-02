package com.cdcex.server;

import com.cdcex.core.Failure;
import java.net.*;
import java.sql.*;
import java.util.*;
import javax.net.ssl.SSLException;

/** Conservative same-generation restart policy; unclassified or semantic faults require review. */
final class RecoveryEligibility {
    static boolean transientNetwork(Throwable failure){
        if(!Failure.describe(failure).code().equals("OPERATION_FAILED"))return false;
        Set<Throwable> seen=Collections.newSetFromMap(new IdentityHashMap<>());
        boolean network=false;
        for(Throwable cause=failure;cause!=null&&seen.add(cause);cause=cause.getCause()){
            if(cause instanceof IllegalArgumentException||cause instanceof SecurityException||cause instanceof InterruptedException||cause instanceof SSLException)return false;
            if(cause instanceof SQLException sql){
                String state=sql.getSQLState();
                if(state!=null&&!state.isBlank()&&!state.startsWith("08"))return false;
                if(state!=null&&state.startsWith("08"))network=true;
            }
            if(cause instanceof ConnectException||cause instanceof SocketTimeoutException||cause instanceof SocketException||
                cause instanceof com.mongodb.MongoSocketException||cause instanceof org.apache.kafka.common.errors.NetworkException)network=true;
            String message=Objects.toString(cause.getMessage(),"").toLowerCase(Locale.ROOT);
            if(message.contains("authentication failed")||message.contains("access denied")||message.contains("certificate")||message.contains("permission denied")||message.contains("offset expired"))return false;
        }
        return network;
    }
}
