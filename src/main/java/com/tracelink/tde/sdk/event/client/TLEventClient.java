package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.sdk.models.ContextV1;
import com.tracelink.tde.sdk.models.RequestHeaderV1;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.Date;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;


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
        return circuitBreaker= CircuitBreaker.create(name,vertx);
    }

    private MultiMap setHeaders(Context context) {
        RequestHeaderV1 header = new RequestHeaderV1();
        ContextV1 contextV1 = new ContextV1();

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
    public Single<TLObject> sendRx(String address, Context context, TLObject tlObject) {

        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context));

        CircuitBreaker breaker = CircuitBreaker.create("my-circuit-breaker", vertx,
                new CircuitBreakerOptions()
                .setMaxRetries(3)
                .setMaxFailures(3)// number of failure before opening the circuit

//                .setTimeout(8500) // consider a failure if the operation does not succeed in time

//                .setFallbackOnFailure(false) // do we call the fallback on failure

//                .setResetTimeout(10000) // time spent in open state before attempting to re-try

        );

        System.out.println(breaker.execute( fut -> vertx.eventBus().rxSend(address, Json.encode(tlObject), options).map(msg -> (TLObject) msg.body()).blockingGet()));

        circuitBreaker.rxExecuteCommandWithFallback(
                future->
                        vertx.eventBus().rxSend(address, Json.encode(tlObject),options)
                                .map(msg -> (TLObject) msg.body())
                                .subscribe(
//                                  data-> future.complete(Json.<TLObject>decodeValue(data.body().toString(), TLObject.class)),
//                                  error -> future.fail(error.getMessage())
                                        future::complete,
                                        future::fail
                                ),
                error->{
                    error.printStackTrace();
                    return (TLObject) Json.decodeValue(error.getMessage(),TLObject.class);
                })
                .subscribe(
                );

        return (Single<TLObject>) circuitBreaker.rxExecuteCommandWithFallback(
                future->
                        vertx.eventBus().rxSend(address, Json.encode(tlObject),options)
                                .map(msg -> (TLObject) msg.body())
                                .subscribe(
//                                  data-> future.complete(Json.<TLObject>decodeValue(data.body().toString(), TLObject.class)),
//                                  error -> future.fail(error.getMessage())
                                        future::complete,
                                        future::fail
                                  ),
                error->{
                     error.printStackTrace();
                     return (TLObject) Json.decodeValue(error.getMessage(),TLObject.class);
                })
                .subscribe(
                );
    }
}