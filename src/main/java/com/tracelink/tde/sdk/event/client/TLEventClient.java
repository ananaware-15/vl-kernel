package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.utils.EventUtils;
import io.reactivex.Single;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;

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

    @Override
    public <T extends TLObject> T send(String address, Context context,
                                       TLObject tlObject, Class<T> clazz) throws HttpCodedException {
        // TODO May be a Circuit breaker for this
        DeliveryOptions options = new DeliveryOptions();
        EventUtils header = new EventUtils(context, address);
        options.setHeaders(MultiMap.caseInsensitiveMultiMap().add("headerJson", Json.encode(header.getHeaders())));

        return Try.of(() -> {
            Future<T> doneYet = Future.future();
            vertx.eventBus().send(address, Json.encode(tlObject), options, event -> {
                logger.info("IN HANDLER");
                if (event.succeeded()) {
                    logger.info("ALL GOOD");
                    doneYet.complete();
                } else {
                    logger.error("NOTHING GOOD", event.cause());
                    doneYet.fail(event.cause());
                }
            });

            return doneYet.rxSetHandler().blockingGet();
//            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(sender.blockingGet()
//                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
//            if (headers.getIsErr()) {
//                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
//            }
//            return Json.decodeValue(sender.blockingGet().body().toString(), clazz);
//            return (T) null;
        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));

    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String address,Context context,
                                                 TLObject tlObject, Class<T> clazz) throws HttpCodedException {
        DeliveryOptions options = new DeliveryOptions();
        EventUtils header = new EventUtils(context, address);
        options.setHeaders(MultiMap.caseInsensitiveMultiMap().add("headerJson", Json.encode(header.getHeaders())));
        return circuitBreaker.rxExecuteCommand(future ->
                vertx.eventBus().rxSend(address, Json.encode(tlObject), options)
                        .map(msg -> Try.of(() -> {
                            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(msg
                                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
                            if (headers.getIsErr()) {
                                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
                            }
                            return Json.decodeValue(msg.body().toString(), clazz);
                        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e)))
                        .subscribe(
                                future::complete,
                                future::fail
                        ));
    }
}