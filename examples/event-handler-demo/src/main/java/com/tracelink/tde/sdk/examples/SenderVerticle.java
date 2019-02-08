package com.tracelink.tde.sdk.examples;

import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.events.TLEventHandlerDispatch;
import com.tracelink.tde.sdk.examples.handlers.DemoHandler;
import com.tracelink.tde.sdk.examples.models.HelloRequest;
import com.tracelink.tde.sdk.models.ContextV1;
import com.tracelink.tde.sdk.models.RequestHeaderV1;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;

import java.util.Date;
import java.util.List;
import java.util.UUID;

public class SenderVerticle extends TLBaseVerticle {

    @Override
    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    protected void run() {


        RequestHeaderV1 header = new RequestHeaderV1();
        ContextV1 contextV1 = new ContextV1();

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

        vertx.eventBus().rxSend("demo:hello:v1", Json.encode(request), options)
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
