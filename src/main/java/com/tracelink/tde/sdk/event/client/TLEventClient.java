package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import io.reactivex.Single;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.Date;
import java.util.UUID;


public class TLEventClient implements Events {
    private Logger logger = LoggerFactory.getLogger(TLEventClient.class);

    // TODO Handling Routing Logic

    // TODO Distributed Tracing

    private Vertx vertx;
    //private JaegerTracer tracer;
    private CircuitBreaker circuitBreaker;


    /**
     *
     * @param vertx , takes vertx
     *
     */
    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/) {
        this.vertx = vertx;
        //this.tracer = tracer;
        setupCircuitBreaker("default-app-circuit-breaker",vertx);
    }

    private void setupCircuitBreaker(String name, Vertx vertx) {
        CircuitBreakerOptions cbOptions = new CircuitBreakerOptions()
                .setMaxFailures(2)
                .setTimeout(5000)
                .setFallbackOnFailure(true)
                .setResetTimeout(20000);
        circuitBreaker = CircuitBreaker.create(name,vertx);
    }

    private MultiMap setHeaders(Context context, String address) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new  HeaderContextV1();

        // TODO Discussion to be done on handling the AUTHZ Token

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName(address)
                .withEventVersion("v1")
                .withContext(contextV1)
                .withLicensePlate(context.eventHeaders().licensePlate())
                .withLocalizationCode(context.eventHeaders().localizationCode())
                .withIsMock(true);

        return MultiMap.caseInsensitiveMultiMap().add("headerJson", Json.encode(header));
    }


    @Override
    public  <T extends TLObject> T send(String address, Context context,TLObject tlObject, Class<T> clazz) {
        // TODO May be a Circuit breaker for this
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context,address));
        Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject), options);
        T resp =  Json.decodeValue(sender.blockingGet().body().toString(),clazz);
        return resp;
    }

    @Override
    public <T extends TLObject> Single<T> sendRX(String address, Context context, TLObject tlObject, Class<T> clazz) {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context,address));
        return circuitBreaker.rxExecuteCommandWithFallback(future ->
                        vertx.eventBus().rxSend(address, Json.encode(tlObject), options)
                                .map(msg -> Json.decodeValue(msg.body().toString(),clazz))
                                .subscribe(
                                        future::complete,
                                        future::fail
                                ),
                error -> {
                    error.printStackTrace();
                    return Json.decodeValue(error.getMessage(), clazz);
                });
    }
}