package com.cdcex.server;

import com.cdcex.core.EventCodec;
import jakarta.mail.*;
import jakarta.mail.internet.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;

/** Deployment-controlled destinations only. Never accept notification URLs from HTTP request bodies. */
final class NotificationChannels {
    record Event(String eventId,long alertId,String taskId,String condition,String code,long openedAt){}
    interface Channel {
        String key();
        String type();
        boolean send(Event event)throws Exception;
    }
    static List<Channel> configured(Map<String,String> env){
        List<Channel> channels=new ArrayList<>();
        String webhook=env.getOrDefault("CDC_ALERT_WEBHOOK_URL","");
        if(!webhook.isBlank())channels.add(new Webhook(webhook,env.getOrDefault("CDC_ALERT_WEBHOOK_SECRET",""),env.getOrDefault("CDC_ALERT_WEBHOOK_BEARER","")));
        if(!env.getOrDefault("CDC_ALERT_SMTP_HOST","").isBlank())channels.add(new Mail(env));
        return List.copyOf(channels);
    }
    private static String body(Event event){
        return EventCodec.json(Map.of("product","EX CDC","event","alert.opened","eventId",event.eventId(),
            "alertId",event.alertId(),"taskId",event.taskId(),"condition",event.condition(),"code",event.code(),"openedAt",event.openedAt()));
    }
    static final class Webhook implements Channel{
        private final URI url;
        private final String secret,bearer,key;
        private final HttpClient client=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5))
            .followRedirects(HttpClient.Redirect.NEVER).build();
        Webhook(String value,String secret,String bearer){
            try{url=URI.create(value);}catch(Exception e){throw new IllegalArgumentException("Invalid webhook destination");}
            if(!"https".equalsIgnoreCase(url.getScheme())||url.getHost()==null||url.getUserInfo()!=null||url.getFragment()!=null||url.getRawQuery()!=null)
                throw new IllegalArgumentException("Webhook requires HTTPS and no embedded credentials, query or fragment");
            if(secret.length()>4096||bearer.length()>4096||bearer.chars().anyMatch(c->c<32||c>126))throw new IllegalArgumentException("Invalid webhook credentials");
            this.secret=secret;this.bearer=bearer;key="WEBHOOK:"+EventCodec.digest(List.of(url.toASCIIString()));
        }
        public String key(){return key;}
        public String type(){return "WEBHOOK";}
        public boolean send(Event e)throws Exception{
            String body=body(e),timestamp=Long.toString(Instant.now().getEpochSecond());
            var builder=HttpRequest.newBuilder(url).timeout(Duration.ofSeconds(15))
                .header("Content-Type","application/json").header("Idempotency-Key",e.eventId())
                .header("X-EX-CDC-Timestamp",timestamp);
            if(!bearer.isBlank())builder.header("Authorization","Bearer "+bearer);
            if(!secret.isBlank()){
                Mac mac=Mac.getInstance("HmacSHA256");mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8),"HmacSHA256"));
                builder.header("X-EX-CDC-Signature","sha256="+HexFormat.of().formatHex(mac.doFinal((timestamp+"."+body).getBytes(StandardCharsets.UTF_8))));
            }
            var result=client.send(builder.POST(HttpRequest.BodyPublishers.ofString(body)).build(),HttpResponse.BodyHandlers.discarding());
            int status=result.statusCode();
            if(status>=200&&status<300)return true;
            if(status==408||status==429||status>=500)throw new java.io.IOException("Retryable webhook response");
            return false;
        }
    }
    static final class Mail implements Channel{
        private final String host,user,password,key,mode;
        private final int port;
        private final InternetAddress from;
        private final InternetAddress[] to;
        Mail(Map<String,String> env){
            host=env.getOrDefault("CDC_ALERT_SMTP_HOST","");
            mode=env.getOrDefault("CDC_ALERT_SMTP_TLS","STARTTLS").toUpperCase(Locale.ROOT);
            if(!host.matches("[A-Za-z0-9.-]{1,253}")||!Set.of("STARTTLS","SSL").contains(mode))throw new IllegalArgumentException("Invalid SMTP host or TLS mode");
            port=Integer.parseInt(env.getOrDefault("CDC_ALERT_SMTP_PORT",mode.equals("SSL")?"465":"587"));
            if(port<1||port>65535)throw new IllegalArgumentException("Invalid SMTP port");
            user=env.getOrDefault("CDC_ALERT_SMTP_USER","");password=env.getOrDefault("CDC_ALERT_SMTP_PASSWORD","");
            if(user.isBlank()!=password.isBlank())throw new IllegalArgumentException("SMTP username and password must be supplied together");
            try{
                from=new InternetAddress(env.getOrDefault("CDC_ALERT_SMTP_FROM",""),true);from.validate();
                to=InternetAddress.parse(env.getOrDefault("CDC_ALERT_SMTP_TO",""),true);
                if(to.length==0||to.length>100)throw new IllegalArgumentException("Invalid recipient list");
                for(var address:to){address.validate();if(address.isGroup())throw new IllegalArgumentException("SMTP address groups not supported");}
            }catch(Exception e){throw new IllegalArgumentException("Invalid SMTP sender or recipients");}
            key="EMAIL:"+EventCodec.digest(List.of(host,port,mode,user,from.toString(),Arrays.stream(to).map(InternetAddress::toString).toList()));
        }
        public String key(){return key;}
        public String type(){return "EMAIL";}
        public boolean send(Event event)throws Exception{
            Properties p=new Properties();String prefix="mail.smtp.";
            p.setProperty(prefix+"host",host);p.setProperty(prefix+"port",Integer.toString(port));
            p.setProperty(prefix+"auth",Boolean.toString(!user.isBlank()));
            p.setProperty(prefix+"ssl.checkserveridentity","true");
            p.setProperty(prefix+"connectiontimeout","5000");p.setProperty(prefix+"timeout","10000");p.setProperty(prefix+"writetimeout","10000");
            p.setProperty(prefix+"ssl.enable",Boolean.toString(mode.equals("SSL")));
            p.setProperty(prefix+"starttls.enable",Boolean.toString(mode.equals("STARTTLS")));
            p.setProperty(prefix+"starttls.required",Boolean.toString(mode.equals("STARTTLS")));
            Session session=Session.getInstance(p);
            MimeMessage msg=new MimeMessage(session){
                @Override protected void updateMessageID()throws MessagingException{
                    setHeader("Message-ID","<"+event.eventId()+"@ex-cdc.invalid>");
                }
            };
            msg.setFrom(from);msg.setRecipients(Message.RecipientType.TO,to);msg.setSubject("[EX CDC] "+event.condition()+" — "+event.taskId(),"UTF-8");
            msg.setText("Task: "+event.taskId()+"\nCondition: "+event.condition()+"\nFault: "+event.code()+"\nOpened: "+Instant.ofEpochMilli(event.openedAt())+"\nEvent ID: "+event.eventId()+"\nReview the EX CDC operations center.","UTF-8");
            msg.setSentDate(new Date());
            try{Transport.send(msg,user.isBlank()?null:user,password.isBlank()?null:password);return true;}
            catch(AuthenticationFailedException e){return false;}
        }
    }
}
