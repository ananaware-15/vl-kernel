package com.tracelink.tde.sdk.eventClient;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.models.HelloRequest;
import com.tracelink.tde.sdk.models.HelloResponse;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import junit.framework.TestCase;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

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
    public void testEventClientSend() throws HttpCodedException {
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
        String messageRecieved = eventClient.send("demo:hello:v1", cont, req, HelloResponse.class).getMessage();
        assertEquals(resp.getMessage(), messageRecieved);
    }

    @Test
    public void testEventClientSend_MismatchResponse() throws HttpCodedException {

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
        try {
            String messageRecieved = eventClient.send("demo:hello:v1", cont, req, TestClass.class).getMessage();
            assertTrue(false);
        } catch ( DecodeException d) {
            //expected
        }

    }


    @Test
    public void testEventClientSendRX() throws HttpCodedException {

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
        eventClient.sendRx("demo:hello:v1", cont, req, HelloResponse.class)
                .doOnSuccess(r-> assertEquals(resp.getMessage(), r.getMessage()))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertComplete()
                .assertNoErrors()
                .assertNoTimeout();

    }

    @Test
    public void testEventClientSendRXFails_HandlerAddress() throws HttpCodedException {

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
        eventClient.sendRx("demo:hello:v2", cont, req, HelloResponse.class)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNotComplete()
                .assertError(Throwable.class)
                .assertNoTimeout();

    }
    @Test
    public void testEventClientSendRXFails_ResponseMismatch() throws HttpCodedException {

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
        eventClient.sendRx("demo:hello:v1", cont, req,TestClass.class)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNotComplete()
                .assertError(Throwable.class)
                .assertNoTimeout();

    }
    class TestClass implements TLObject {
        public String getMessage() {
            return "";
        }
    }
}
