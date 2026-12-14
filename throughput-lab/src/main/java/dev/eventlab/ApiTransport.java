package dev.eventlab;

import jakarta.servlet.*;
import jakarta.servlet.http.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.ServletRegistrationBean;
import org.springframework.context.annotation.*;
import org.springframework.web.filter.ServerHttpObservationFilter;
import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntPredicate;

@Configuration
@Profile("api")
class ApiTransport {
    @Bean
    @ConditionalOnProperty(name="lab.http-engine",havingValue="servlet")
    ServletRegistrationBean<DirectServlet> directAdmission(Admission admission) {
        var registration=new ServletRegistrationBean<>(new DirectServlet(admission),"/runs/*");
        registration.setAsyncSupported(true);return registration;
    }
    static final class DirectServlet extends HttpServlet {
        private final Admission admission;
        DirectServlet(Admission admission) {this.admission=admission;}
        @Override protected void doPost(HttpServletRequest request,HttpServletResponse response) throws IOException {
            long started=System.nanoTime();
            // Use a fixed path tag; raw run/event UUIDs must never become metric labels.
            ServerHttpObservationFilter.findObservationContext(request).ifPresent(context -> context.setPathPattern("/runs/{runId}/events/{eventId}"));
            String path=request.getPathInfo();String[] parts=path==null?new String[0]:path.split("/",-1);
            if(parts.length!=4||!parts[2].equals("events")) {response.setStatus(404);return;}
            UUID run,event;
            try {run=UUID.fromString(parts[1]);event=UUID.fromString(parts[3]);}
            catch(IllegalArgumentException invalid) {response.setStatus(400);return;}
            var async=request.startAsync(request,response);async.setTimeout(17000);
            var finished=new AtomicBoolean();
            var callbackAt=new java.util.concurrent.atomic.AtomicLong();
            IntPredicate deliver=status -> {
                if(!finished.compareAndSet(false,true))return false;
                try {
                    var target=(HttpServletResponse)async.getResponse();
                    target.setStatus(status);target.setContentLength(0);
                    if(status==202) {
                        target.setHeader(Admission.ACK_HEADER,Long.toString(callbackAt.get()));
                    }
                    async.complete();return true;
                } catch(IllegalStateException disconnected) {return false;}
            };
            async.addListener(new AsyncListener() {
                @Override public void onTimeout(AsyncEvent event) {admission.respond(503,deliver);}
                @Override public void onError(AsyncEvent event) {finished.set(true);}
                @Override public void onComplete(AsyncEvent event) {finished.set(true);admission.completed(started,true);}
                @Override public void onStartAsync(AsyncEvent event) {}
            });
            admission.publish(run,event,request).whenComplete((outcome,error) -> {
                if(error==null)callbackAt.set(outcome.callbackNs());
                admission.respond(error==null?outcome.status():503,deliver);
            });
        }
    }
}
