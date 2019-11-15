package com.tracelink.dnp.sdk.events.client;

import com.google.common.base.Strings;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.reactivex.Single;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.core.MultiMap;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

public class TLEventClient implements Events {

    private final EventBus eventBus;
    private Logger logger = LoggerFactory.getLogger(TLEventClient.class);
    private static final String FORWARDING_SERVICE_COMMON_ADDR = "forward-event";

    // TODO Handling Routing Logic

    // TODO Distributed Tracing

    private Vertx vertx;

    //private JaegerTracer tracer;
    private PrefixLookupManager prefixLookupManager;
    //private CircuitBreaker circuitBreaker;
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
        this.eventBus = vertx.eventBus();
        this.prefixLookupManager = prefixLookupManager;
        //setupCircuitBreaker("default-app-circuit-breaker", vertx);
    }

//    private void setupCircuitBreaker(String name, Vertx vertx) {
//        // TODO parameters should be configurable, should load from config. Okay for now.
//        CircuitBreakerOptions cbOptions = new CircuitBreakerOptions()
//                .setMaxFailures(1)
//                .setTimeout(-1)
//                //.setTimeout(5000)
//                .setFallbackOnFailure(true)
//                .setNotificationPeriod(0)
//                .setResetTimeout(20000);
//
//        circuitBreaker = CircuitBreaker.create(name, vertx, cbOptions);
//    }

    @Override
    public <T extends TLObject> T send(String topic, Context context,
                                       TLObject data, Class<T> clazz) throws HttpCodedException {

        return getAppName(topic, context)
                .mapTry(appName -> send(topic, appName, context, data, clazz))
                .orElseThrow(e -> (HttpCodedException) e);
    }

    @Override
    public <T extends TLObject> T send(String topic, String appName, Context context, TLObject data, Class<T> clazz)
            throws HttpCodedException {

        return Try.of(() -> {
            String owner = context.eventHeaders().ownerId();
            logger.debug(String.format("appName is %s, owner is %s, topic is %s", appName, owner, topic));
            return sendRx(topic, appName, context, data, clazz).blockingGet();
        }).orElseThrow(e -> {
            logger.error("Yo error : " + e.getMessage());
            return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e);
        });
    }

    @Override
    public Optional<String> send(String topic, Context context,
                                 String serializedRequest) throws HttpCodedException {
        return getAppName(topic, context)
                .mapTry(appName -> send(topic, appName, context, serializedRequest))
                .orElseThrow(e -> (HttpCodedException) e);
    }

    @Override
    public Optional<String> send(String topic, String appName, Context context, String serializedRequest)
            throws HttpCodedException {

        return Try.ofNullable(serializedRequest)
                .map(tlRequest -> {
                    return sendRx(topic, appName, context, serializedRequest)
                            .map(Optional::ofNullable)
                            .blockingGet();
                })
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public Optional<String> send(String topic, Context context,
                                 TLObject data) throws HttpCodedException {
        return getAppName(topic, context)
                .mapTry(appName -> send(topic, appName, context, data))
                .get();
    }

    @Override
    public Optional<String> send(String topic, String appName, Context context, TLObject data)
            throws HttpCodedException {

        return Try.of(() -> sendRx(topic, appName, context, data)
                .map(Optional::ofNullable)
                .blockingGet())
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String topic,Context context, TLObject data, Class<T> clazz) {
        return getAppName(topic, context)
                .map(appName -> sendRx(topic, appName, context, data, clazz))
                .getOrElseGet(Single::error);
    }

    @Override
    public Single<String> sendRx(String topic, Context context, TLObject data) {
        return getAppName(topic, context)
                .map(appName -> sendRx(topic, appName, context, data))
                .getOrElseGet(Single::error);
    }

    @Override
    public Single<String> sendRx(String topic, String appName, Context context, TLObject data) {

        return sendMsg(topic, appName, data, context)
                .flatMap(this::getBodyFromMessage);

//        return circuitBreaker.rxExecuteCommand(future ->
//                sendMsg(topic, appName, data, context)
//                        .flatMap(this::getBodyFromMessage)
//                        .subscribe(future::complete, future::fail)
//        );
    }

    @Override
    public Single<String> sendRx(String topic, String appName, Context context, String data) {
        return sendMsg(topic, appName, data, context)
                .flatMap(this::getBodyFromMessage);
//        return circuitBreaker.rxExecuteCommand(future ->
//                sendMsg(topic, appName, data, context)
//                        .flatMap(this::getBodyFromMessage)
//                        .subscribe(future::complete, future::fail)
//        );
    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String topic, String appName, Context context, TLObject data,
                                                 Class<T> clazz) {
        return sendMsg(topic, appName, data, context)
                .flatMap(msg -> getBodyFromMessage(msg, clazz));
//        return circuitBreaker.rxExecuteCommand(future -> {
//            sendMsg(topic, appName, data, context)
//                    .flatMap(msg -> getBodyFromMessage(msg, clazz))
//                    .subscribe(future::complete, future::fail);
//        });
    }

    private Single<Message<Object>> sendMsg(String topic, String appName, String data, Context context) {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV2(context.eventHeaders(), topic)).orElse("")
                )
        );
        String owner = context.eventHeaders().ownerId();
        logger.debug(String.format("appName is %s, owner is %s, topic is %s", appName, owner, topic));
        // If disable routing, will only send message based on topic
        if (propertiesUtils.disableRouting()) {
            return this.eventBus.rxSend(topic, data, options);
        } else {
            return prefixLookupManager
                    .getPrefix(appName, owner, topic)
                    .flatMap(prefix -> {
                        if (prefix.contains(FORWARDING_SERVICE_COMMON_ADDR)) {
                            return this.eventBus.rxSend(prefix, data, options);
                        } else {
                            return this.eventBus.rxSend(prefix + topic, data, options);
                        }
                    });
        }
    }

    private Single<Message<Object>> sendMsg(String topic, String appName, TLObject data, Context context) {
        DeliveryOptions options = new DeliveryOptions();
        options.setHeaders(
                MultiMap.caseInsensitiveMultiMap().add("headerJson",
                        Json.encode(utils.createHeaderV2(context.eventHeaders(), topic)).orElse("")
                )
        );
        String owner = context.eventHeaders().ownerId();
        logger.debug(String.format("appName is %s, owner is %s, topic is %s", appName, owner, topic));
        // If disable routing, will only send message based on topic
        if (propertiesUtils.disableRouting()) {
            return this.eventBus.rxSend(topic, Json.encode(data).orElse(""), options);
        } else {
            return prefixLookupManager
                    .getPrefix(appName, owner, topic)
                    .flatMap(prefix -> {
                        if (prefix.contains(FORWARDING_SERVICE_COMMON_ADDR)) {
                            return this.eventBus.rxSend(prefix, Json.encode(data).orElse(""), options);
                        } else {
                            return this.eventBus.rxSend(prefix + topic, Json.encode(data).orElse(""), options);
                        }
                    });
        }
    }

    private Try<String> getAppName(String topic, Context context) {
        return Try.ofNullable(context)
                .map(Context::eventHeaders)
                .map(EventHeaders::appName)
                .filter(StringUtils::isNotEmpty)
                .recover(e -> StringUtils.substringBefore(topic, ":"))
                .filter(StringUtils::isNotEmpty)
                .mapException(e -> new HttpCodedException(HandlerErrorCode._404_NOT_FOUND,
                        "Invalid topic, doesn't include appName"));
    }

    private Try<HeadersInternalResponseHeaderV2> transformExceptionOnError(HeadersInternalResponseHeaderV2 headers) {
        return Try.ofNullable(headers)
                .filter(h -> !h.getIsErr())
                .mapException(e -> new HttpCodedException(headers.getErrCode(), headers.getErrMsg()));
    }

    private <T extends TLObject> Single<T> getBodyFromMessage(Message<Object> msg, Class<T> clazz) {
        return Json.decodeValue(msg.getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV2.class)
                .flatMap(this::transformExceptionOnError)
                .flatMap(h -> Json.decodeValue(msg.body().toString(), clazz))
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private Single<String> getBodyFromMessage(Message<Object> msg) {
        return Json.decodeValue(msg.getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV2.class)
                .flatMap(this::transformExceptionOnError)
                .map(h -> msg.body().toString())
                .map(Single::just)
                .getOrElseGet(Single::error);
    }
}