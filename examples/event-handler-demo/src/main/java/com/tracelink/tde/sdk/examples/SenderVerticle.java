package com.tracelink.tde.sdk.examples;

import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.examples.models.HelloResponse;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;


import java.util.Date;
import java.util.UUID;

public class SenderVerticle extends TLBaseVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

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
    @Override
    protected void run() {


        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello-request:v1")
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
            //System.out.println("message  " + msg.headers());
            //msg.reply("Hello from the other side");
        });

        TLEventClient eventClient = new TLEventClient(vertx);

        HelloRequest req = new HelloRequest();
        req.setMessage("Hello from the World ");

        Context cont = setContext();

        HelloResponse resp = new HelloResponse();

        eventClient.send("demo:hello:v1", cont, req);

        System.out.println(resp);


        vertx.eventBus().rxSend("demo:hello-request:v1", Json.encode(request), options)
                .subscribe(msg -> logger.info(msg.body()));

    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {

    }
}
