package com.tracelink.tde.sdk.event.client;

import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.tde.api.functional.Try;
import com.tracelink.tde.sdk.utils.EventUtils;
import com.tracelink.tde.sdk.utils.PrefixLookupManagerVertex;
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

public class TLEventClient implements Events {
    private Logger logger = LoggerFactory.getLogger(TLEventClient.class);

    // TODO Handling Routing Logic

    // TODO Distributed Tracing

    private Vertx vertx;
    //private JaegerTracer tracer;
    private PrefixLookupManager prefixLookupManager;
    private CircuitBreaker circuitBreaker;
    private EventUtils utils = new EventUtils();

    /**
     * Constructor for TLEventClient
     *
     * @param vertx pass the vertx context
     */
    public TLEventClient(Vertx vertx /*, JaegerTracer tracer*/, PrefixLookupManager prefixLookupManager) {
        this.vertx = vertx;
        //this.tracer = tracer;
        this.prefixLookupManager = prefixLookupManager;
        setupCircuitBreaker("default-app-circuit-breaker", vertx);
    }

    private void setupCircuitBreaker(String name, Vertx vertx) {
        // TODO parameters should be configurable, should load from config. Okay for now.
        CircuitBreakerOptions cbOptions = new CircuitBreakerOptions()
                .setMaxFailures(1)
                .setTimeout(5000)
                .setFallbackOnFailure(true)
                .setNotificationPeriod(0)
                .setResetTimeout(20000);

        circuitBreaker = CircuitBreaker.create(name, vertx, cbOptions)
                .openHandler(v -> {
                    logger.info("Circuit opened");
                }).closeHandler(v -> {
                    logger.info("Circuit closed");
                });
    }

//    @Override
//    public <T extends TLObject> T send(String topic, String prefix, Context context,
//                                       TLObject tlObject, Class<T> clazz) throws HttpCodedException {
//        // TODO May be a Circuit breaker for this
//        DeliveryOptions options = new DeliveryOptions();
//        options.setHeaders(
//                MultiMap.caseInsensitiveMultiMap().add("headerJson",
//                        Json.encode(utils.createHeaderV1(context.eventHeaders(), topic))
//                )
//        );
//
//        return Try.of(() -> {
//            Single<Message<Object>> sender = vertx.eventBus().rxSend(prefix + topic, Json.encode(tlObject), options);
//            final Message<Object> objectMessage = sender.blockingGet();
//            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(objectMessage
//                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
//            if (headers.getIsErr()) {
//                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
//            }
//            return Json.decodeValue(objectMessage.body().toString(), clazz);
//        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
//
//    }



    @Override
    public <T extends TLObject> T send(String address, Context context,
                                       TLObject tlObject, Class<T> clazz) throws HttpCodedException {
        // TODO May be a Circuit breaker for this
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV1(context.eventHeaders(), address))
                )
        );

        return Try.of(() -> {

            Single<Message<Object>> sender = vertx.eventBus().rxSend(address, Json.encode(tlObject), options);
            final Message<Object> objectMessage = sender.blockingGet();
            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(objectMessage
                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
            if (headers.getIsErr()) {
                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
            }
            return Json.decodeValue(objectMessage.body().toString(), clazz);
        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));

    }

//    @Override
//    public <T extends TLObject> Single<T> sendRx(String topic, String prefix, Context context,
//                                                 TLObject tlObject, Class<T> clazz) throws HttpCodedException {
//        DeliveryOptions options = new DeliveryOptions();
//        options.setHeaders(
//                MultiMap.caseInsensitiveMultiMap().add("headerJson",
//                        Json.encode(utils.createHeaderV1(context.eventHeaders(), topic))
//                )
//        );
//        return circuitBreaker.rxExecuteCommand(future ->
//                vertx.eventBus().rxSend(prefix + topic, Json.encode(tlObject), options)
//                        .map(msg -> Try.of(() -> {
//                            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(msg
//                                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
//                            if (headers.getIsErr()) {
//                                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
//                            }
//                            return Json.decodeValue(msg.body().toString(), clazz);
//                        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e)))
//                        .subscribe(
//                                future::complete,
//                                future::fail
//                        ));
//    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String address,Context context,
                                                 TLObject tlObject, Class<T> clazz) throws HttpCodedException {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV1(context.eventHeaders(), address))
                )
        );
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