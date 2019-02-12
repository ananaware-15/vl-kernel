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


public class TLEventClient implements Events {
    /*
     * Context we will get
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
        getCircuitBreaker();
    }

    //Circuit Breaker to handle the retries and failures

    private void createCircuitBreaker(String name, Vertx vertx) {
        CircuitBreakerOptions cbOptions = new CircuitBreakerOptions()
                .setMaxFailures(2)
                .setTimeout(5000)
                .setFallbackOnFailure(true)
                .setResetTimeout(20000);
        circuitBreaker = CircuitBreaker.create(name,vertx,cbOptions);
    }

    private CircuitBreaker getCircuitBreaker() {
        createCircuitBreaker("vertx-cb",vertx);
        return circuitBreaker;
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
        TLObject response;
        Single<Message<Object>> sender =  vertx.eventBus().rxSend(address, Json.encode(tlObject), options);
        return response = (TLObject) sender.blockingGet().body();

    }

    @Override
    public Single<TLObject> sendRX(String address, Context context, TLObject tlObject) {

        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context));
        System.out.println(context.eventHeaders().eventTopic());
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
                         data->System.out.println("data"+data),
                         Throwable::printStackTrace
                );

    }
}