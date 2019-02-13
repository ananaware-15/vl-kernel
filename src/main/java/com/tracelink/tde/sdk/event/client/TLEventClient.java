package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import io.reactivex.Single;
import io.reactivex.SingleObserver;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.MultiMap;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.Date;
import java.util.UUID;


public class TLEventClient implements Events {
    /*
     * Add in method signature
     * Event Header in the context
     * Extract it
     * set the delivery options in the header and send the the options with the payload
     * Try catch with error handling
     * handle 503
     * non retriable header
     *
     */


    // TODO Handling Routing Logic

    private Vertx vertx;
    //private JaegerTracer tracer;
    private CircuitBreaker circuitBreaker;


    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/) {
        this.vertx = vertx;
        //this.tracer = tracer;
        setupCircuitBreaker("default-app-circuit-breaker",vertx);
    }

    //Circuit Breaker to handle the retries and failures

    public CircuitBreaker getCircuitBreaker() {
        return circuitBreaker;
    }

    private CircuitBreaker setupCircuitBreaker(String name, Vertx vertx) {
        CircuitBreakerOptions cbOptions = new CircuitBreakerOptions()
                .setMaxFailures(2)
                .setTimeout(5000)
                .setFallbackOnFailure(true)
                .setResetTimeout(20000);
        return circuitBreaker = CircuitBreaker.create(name,vertx);
    }

    private MultiMap setHeaders(Context context) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();

        HeaderContextV1 contextV1 = new  HeaderContextV1();

        // TODO Discussion to be done on handling the AUTHZ Token

        contextV1.withAuthzToken("Authz")
                .withEventId(UUID.randomUUID().toString())
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());


        header.withEventName(context.eventHeaders().eventTopic())
                .withEventVersion("v1")
                .withContext(contextV1)
                .withLicensePlate(context.eventHeaders().licensePlate())
                .withLocalizationCode(context.eventHeaders().localizationCode())
                .withIsMock(true);

        return MultiMap.caseInsensitiveMultiMap().add("headerJson", Json.encode(header));
    }


    @Override
    public TLObject send(String address, Context context, TLObject tlObject) {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context));

        System.out.println("My TLObject: " + Json.encode(tlObject));

        Single<Message<TLObject>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject), options);

        try {
            Thread.sleep(10000);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }

        TLObject resp = sender.blockingGet().body();
        System.out.println(resp);

        System.out.println("From the reponse world" + resp);
        //System.out.println(" Hello " + sender.blockingGet().body() + " Headers " + sender.blockingGet().headers());
        //System.out.println(sender.blockingGet().body());

        return sender.blockingGet().body();



    }

    @Override
    public <T extends TLObject> Single<T> sendRX(String address, Context context, TLObject tlObject, Class<T> clazz) {
        circuitBreaker= getCircuitBreaker();
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context));
        return circuitBreaker.rxExecuteCommandWithFallback(future ->
                        vertx.eventBus().rxSend(address, Json.encode(tlObject),options)
                                .map(msg ->
                                {
                                    System.out.println("returning: yy " + msg.body().toString());

                                    try {
                                        var v = Json.decodeValue(msg.body().toString(), clazz);
                                        System.out.println("returning: " + v.getClass().getName());
                                        return v;
                                    } catch (Throwable ex) {
                                        ex.printStackTrace();
                                        var v = Json.decodeValue(msg.body().toString(), clazz);
                                        return v;
                                    }

                                } )
                                .subscribe(

//                                        data-> future.complete(Json.<TLObject>decodeValue(data., TLObject.class)),
                                        future::complete,
                                        future::fail
                                ),
                error -> {
                    error.printStackTrace();
                    return Json.decodeValue(error.getMessage(), clazz);
                });
//                .subscribe();
        // return (SingleObserver<TLObject>)  sub.subscribe();
    }
}