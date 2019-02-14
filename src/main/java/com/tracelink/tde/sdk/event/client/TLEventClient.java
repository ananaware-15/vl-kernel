package com.tracelink.tde.sdk.event.client;

import com.sun.jdi.InternalException;
import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.utils.Utils;
import io.reactivex.Single;
import io.reactivex.internal.operators.single.SingleError;
import io.reactivex.internal.operators.single.SingleOnErrorReturn;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

import java.util.Date;


public class TLEventClient implements Events {
    private Logger logger = LoggerFactory.getLogger(TLEventClient.class);

    // TODO Handling Routing Logic

    // TODO Distributed Tracing

    private Vertx vertx;
    //private JaegerTracer tracer;
    private CircuitBreaker circuitBreaker;


    /**
     * Constructor for TLEventClient
     * @param vertx pass the vertx context
     *
     */
    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/) {
        this.vertx = vertx;
        //this.tracer = tracer;
        setupCircuitBreaker("default-app-circuit-breaker",vertx);
    }

    private void setupCircuitBreaker(String name, Vertx vertx) {
        // TODO parameters should be configurable, should load from config. Okay for now.
        CircuitBreakerOptions cbOptions = new CircuitBreakerOptions()
                .setMaxFailures(1)
                .setTimeout(5000)
                .setFallbackOnFailure(true)
                .setResetTimeout(20000);
        circuitBreaker = CircuitBreaker.create(name,vertx);
    }

    // TODO Setting up of headers might have to be moved to a separate class
    private MultiMap setHeaders(Context context, String address) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new  HeaderContextV1();

        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken("Authz")
                .withEventId(Utils.uid())
                .withOwnerId(Utils.uid())
                .withPublisher(Utils.uid())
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
        Single<Message<Object>> sender =
                Try.of(() -> vertx.eventBus().rxSend(address, Json.encode(tlObject), options))
                        .orElseThrow(e -> {
                            logger.error("Failed to send through event bus", e);
                            return new InternalException();
                        });

        // if the decode fails; return the decode exception
        return Try.of(() -> Json.decodeValue(sender.blockingGet().body().toString(), clazz))
                .orElseThrow(e -> {
                    logger.error("Failed to decode the message");
                    return new DecodeException();
                });
    }

    @Override
    public <T extends TLObject> Single<T> sendRx( String address, Context context, TLObject tlObject, Class<T> clazz) throws HttpCodedException {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(setHeaders(context,address));
        return circuitBreaker.rxExecuteCommand(future ->
                vertx.eventBus().rxSend(address, Json.encode(tlObject), options)
                        .map(msg ->
                                Try.of(() -> {
                                    HeadersInternalResponseHeaderV1 headers = Json.decodeValue( msg.getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
                                    if(headers.getIsErr()) {
                                       throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg() );
                                    }
                                    return Json.decodeValue(msg.body().toString(), clazz);
                                }).orElseThrow(e -> {
                                    if ( e instanceof  Exception) {
                                        return (Exception) e;
                                    }
                                    return new IllegalStateException("Error: " + e.getMessage() );
                                }))
                        .subscribe(
                                future::complete,
                                future::fail
                        ));
    }
}