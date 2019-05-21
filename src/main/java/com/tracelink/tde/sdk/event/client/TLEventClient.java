package com.tracelink.tde.sdk.event.client;

import com.google.common.base.Strings;
import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.context.Events;
import com.tracelink.tde.api.context.PrefixLookupManager;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.utils.EventUtils;
import com.tracelink.tde.sdk.utils.PropertiesUtils;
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

import java.util.Optional;

public class TLEventClient implements Events {
    private Logger logger = LoggerFactory.getLogger(TLEventClient.class);

    // TODO Handling Routing Logic

    // TODO Distributed Tracing

    private Vertx vertx;

    //private JaegerTracer tracer;
    private PrefixLookupManager prefixLookupManager;
    private CircuitBreaker circuitBreaker;
    private EventUtils utils = new EventUtils();
    private PropertiesUtils propertiesUtils = new PropertiesUtils();

    /**
     * Constructor for TLEventClient
     * @param vertx                 - pass the vertx context
     * @param prefixLookupManager   - pass the prefix lookup manager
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

    @Override
    public <T extends TLObject> T send(String topic, Context context,
                                       TLObject data, Class<T> clazz) throws HttpCodedException {

        String appName = getAppName(topic, context);
        return send(topic, appName, context, data, clazz);
    }

    @Override
    public <T extends TLObject> T send(String topic, String appName, Context context, TLObject data, Class<T> clazz)
            throws HttpCodedException {
        // TODO May be a Circuit breaker for this
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV1(context.eventHeaders(), topic))
                )
        );

        return Try.of(() -> {
            String owner = context.eventHeaders().ownerId();
            logger.debug(String.format("appName is %s, owner is %s, topic is %s", appName, owner, topic));
            Single<Message<Object>> sender = sendMsg(topic, appName, data, options, owner);

            final Message<Object> objectMessage = sender.blockingGet();
            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(objectMessage
                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
            if (headers.getIsErr()) {
                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
            }
            return Json.decodeValue(objectMessage.body().toString(), clazz);
        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));

    }


    @Override
    public Optional<String> send(String topic, Context context,
                                 TLObject data) throws HttpCodedException {

        String appName = getAppName(topic, context);
        return send(topic, appName, context, data);
    }

    @Override
    public Optional<String> send(String topic, String appName, Context context, TLObject data)
            throws HttpCodedException {
        // TODO May be a Circuit breaker for this
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV1(context.eventHeaders(), topic))
                )
        );

        return Try.of(() -> {
            String owner = context.eventHeaders().ownerId();
            logger.debug(String.format("appName is %s, owner is %s, topic is %s", appName, owner, topic));
            Single<Message<Object>> sender = sendMsg(topic, appName, data, options, owner);

            final Message<Object> objectMessage = sender.blockingGet();
            HeadersInternalResponseHeaderV1 headers = Json.decodeValue(objectMessage
                    .getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV1.class);
            if (headers.getIsErr()) {
                throw new HttpCodedException(headers.getErrCode(), headers.getErrMsg());
            }
            return Optional.ofNullable(objectMessage.body().toString());
        }).orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String topic,Context context,
                                                 TLObject data, Class<T> clazz) throws HttpCodedException {

        String appName = getAppName(topic, context);
        return sendRx(topic, appName, context, data, clazz);
    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String topic, String appName,
                                                 Context context, TLObject data,
                                                 Class<T> clazz) throws HttpCodedException {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV1(context.eventHeaders(), topic))
                )
        );
        return circuitBreaker.rxExecuteCommand(future -> {

            String owner = context.eventHeaders().ownerId();
            logger.debug(String.format("appName is %s, owner is %s, topic is %s", appName, owner, topic));
            sendMsg(topic, appName, data, options, owner)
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
                );
        });
    }

    private Single<Message<Object>> sendMsg(String topic, String appName,
                                            TLObject data, DeliveryOptions options, String owner) {
        // If disable routing, will only send message based on topic
        if (propertiesUtils.disableRouting()) {
            return vertx.eventBus().rxSend(topic, Json.encode(data), options);
        } else {
            return prefixLookupManager
                    .getPrefix(appName, owner, topic)
                    .flatMap(prefix -> vertx.eventBus().rxSend(prefix + topic, Json.encode(data), options));
        }
    }


    private String getAppName(String topic, Context context) throws HttpCodedException {
        String headerAppNameName = context.eventHeaders().appName();

        if (Strings.isNullOrEmpty(headerAppNameName)) {
            int splitIndex = topic.indexOf(':');
            if (splitIndex == -1) {
                throw new HttpCodedException(HandlerErrorCode._404_NOT_FOUND, "Invalid topic, doesn't include appName");
            }
            return topic.substring(0, splitIndex);
        } else {
            return headerAppNameName;
        }
    }
}