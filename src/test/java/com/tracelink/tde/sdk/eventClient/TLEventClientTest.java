package com.tracelink.tde.sdk.eventClient;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
//import com.tracelink.tde.sdk.models.ContextV1;
import com.tracelink.tde.sdk.models.HelloRequest;
import com.tracelink.tde.sdk.models.HelloResponse;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
//import com.tracelink.tde.sdk.models.RequestHeaderV1;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import junit.framework.TestCase;
//import mockit.Injectable;
//import mockit.Mock;
//import mockit.Mocked;
import org.junit.Test;

import java.util.Date;
import java.util.UUID;

/**
 * @author bsingh
 * @Date 2/11/19
 */
public class TLEventClientTest extends TestCase {

private Vertx vertx= Vertx.vertx();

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
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello:v1")
                .withEventVersion("v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        HelloRequest request = new HelloRequest();
        request.setMessage("Hello World");

        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);

        Vertx vertx = Vertx.vertx();

        vertx.eventBus().consumer("demo:hello:v1", msg -> {
            System.out.println("Received Message  is: "+msg.body());
            System.out.println("message  " + msg.headers());
            msg.reply("Hello from the other side");
        });

        TLEventClient eventClient = new TLEventClient(vertx);

        HelloRequest req = new HelloRequest();
        req.setMessage("Hello from the World ");

        Context cont = setContext();

        HelloResponse resp = new HelloResponse();

        eventClient.send("demo:hello:v1", cont, req);

        System.out.println(resp);
    }

    @Test
    public void testEventClientSendRX() {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello:v1")
                .withEventVersion("v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(headerMap);

        Vertx vertx = Vertx.vertx();
        HelloResponse resp = new HelloResponse();
        resp.setMessage("Hello from receiver");

        vertx.eventBus().consumer("demo:hello:v1", msg -> {
            System.out.println("Received Message  is: "+msg.body());
            msg.reply(resp);
        });

        TLEventClient eventClient = new TLEventClient(vertx);

        HelloRequest req = new HelloRequest();
        req.setMessage("I am sent using RX");

        Context cont = setContext();



        eventClient.sendRX("demo:hello:v1", cont, req, HelloResponse.class).subscribe(
                r -> System.out.println("Reply from receiver is:  " + r.getMessage())
        );
//    onSubscribe(
//                t-> System.out.println("asd"+t),
//        );

//        System.out.println("hello i am response "+resp);
    }

}
