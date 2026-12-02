package com.cdcex.server;

import java.util.*;
import java.util.concurrent.*;

/** Single-node durable outbox delivery. Network calls never hold the control or operations DB lock. */
public final class NotificationDispatcher implements AutoCloseable {
    private final OperationsStore store;
    private final Map<String,NotificationChannels.Channel> channels;
    private final ScheduledExecutorService executor;
    private final int maxAttempts;
    public record Status(List<String> channels,Map<String,Long> counts,List<OperationsStore.Notification> recent,String workerStatus){}
    private volatile String status="IDLE";
    public NotificationDispatcher(OperationsStore store,Map<String,String> env)throws Exception{
        this.store=store;
        maxAttempts=Integer.parseInt(env.getOrDefault("CDC_ALERT_MAX_ATTEMPTS","5"));
        if(maxAttempts<1||maxAttempts>20)throw new IllegalArgumentException("Invalid notification attempt budget");
        Map<String,NotificationChannels.Channel> configured=new LinkedHashMap<>();
        for(var c:NotificationChannels.configured(env))configured.put(c.key(),c);
        channels=Map.copyOf(configured);
        store.configureNotifications(channels.keySet());
        executor=Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().daemon().name("cdc-notify").factory());
        if(!channels.isEmpty())executor.scheduleWithFixedDelay(this::tick,1,2,TimeUnit.SECONDS);
    }
    private void tick(){
        try{
            for(int i=0;i<20&&!Thread.currentThread().isInterrupted();i++){
                var job=store.nextNotification(System.currentTimeMillis());
                if(job==null)break;
                var channel=channels.get(job.channelKey());
                if(channel==null){store.finishNotification(job.id(),"CANCELLED","CHANNEL_CHANGED",0);continue;}
                if(job.attempts()>=maxAttempts){store.finishNotification(job.id(),"FAILED","ATTEMPTS_EXHAUSTED",0);continue;}
                store.beginNotification(job.id());
                try{
                    boolean sent=channel.send(new NotificationChannels.Event(job.eventId(),job.alertId(),job.taskId(),job.condition(),job.code(),job.openedAt()));
                    store.finishNotification(job.id(),sent?"SENT":"FAILED",sent?null:"DESTINATION_REJECTED",0);
                }catch(InterruptedException stop){Thread.currentThread().interrupt();return;}
                catch(Exception failure){
                    int attempt=job.attempts()+1;
                    long next=System.currentTimeMillis()+Math.min(3600L,10L*(1L<<Math.min(attempt-1,12)))*1000L;
                    store.finishNotification(job.id(),attempt>=maxAttempts?"FAILED":"PENDING","DELIVERY_FAILED",next);
                }
            }
            status="OK";
        }catch(Exception failure){status="UNAVAILABLE";}
    }
    public Status status()throws Exception{
        return new Status(channels.values().stream().map(NotificationChannels.Channel::type).sorted().toList(),
            store.notificationCounts(),store.notifications(100),channels.isEmpty()?"DISABLED":status);
    }
    @Override public void close()throws InterruptedException{executor.shutdownNow();executor.awaitTermination(30,TimeUnit.SECONDS);}
}
