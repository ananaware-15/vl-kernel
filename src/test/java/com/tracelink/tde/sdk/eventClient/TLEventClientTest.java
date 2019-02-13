package com.tracelink.tde.sdk.eventClient;

import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.models.HelloRequest;
import com.tracelink.tde.sdk.models.HelloResponse;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import junit.framework.TestCase;
import org.junit.Test;

/**
 */
public class TLEventClientTest extends TestCase {
    Vertx vertx = Vertx.vertx();

    private static HeadersInternalRequestHeaderV1 getHeaders() {
        HeadersInternalRequestHeaderV1 headerV1 = new HeadersInternalRequestHeaderV1();
        headerV1.setEventName("abcc:v1");
        headerV1.setEventVersion("v1");
        headerV1.setIsMock(true);
        headerV1.setLicensePlate("lis");
        headerV1.setLocalizationCode("loc");
        headerV1.setCorrelationId("abcc");
        return headerV1;
    }

    private static Context setContext() {
        HeadersInternalRequestHeaderV1 headers = getHeaders();
        Context handlerContext = new DefaultContext(headers);
        return handlerContext;
    }

    @Test
    public void testEventClientSend() {
        HelloResponse resp = new HelloResponse();
        resp.setMessage("Hello from receiver");

        vertx.eventBus().consumer("demo:hello:v1", msg -> {
            System.out.println("Received Message  is: "+msg.body());
            msg.reply(Json.encode(resp));
        });

        TLEventClient eventClient = new TLEventClient(vertx);

        HelloRequest req = new HelloRequest();
        req.setMessage("I am normal send");

        Context cont = setContext();

        HelloResponse helloResponse = eventClient.send("demo:hello:v1", cont, req, HelloResponse.class);

        System.out.println("H: " + helloResponse.getMessage());
        assertEquals("Hello from receiver", helloResponse.getMessage() );
    }

    @Test
    public void testEventClientSendRX() {

        TLEventClient eventClient = new TLEventClient(vertx);

        HelloRequest req = new HelloRequest();
        req.setMessage("I am sent using RX");

        Context cont = setContext();

        HelloResponse resp = new HelloResponse();
        resp.setMessage("Hello from receiver");

        vertx.eventBus().consumer("demo:hello:v1", msg -> {
            System.out.println("Received Message  is: "+msg.body());
            msg.reply(Json.encode(resp));
        });

        eventClient.sendRX("demo:hello:v1", cont, req, HelloResponse.class)
                .doOnSuccess(r-> System.out.println("onsucess: "+r.getMessage()))
                .doOnError(Throwable::printStackTrace).subscribe();
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }
}
