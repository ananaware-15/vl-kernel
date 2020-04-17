package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.events.client.models.HeaderInfo;
import com.tracelink.dnp.sdk.events.client.models.TopicAndDeliveryOptions;
import com.tracelink.dnp.sdk.events.client.models.VertxEvent;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

public class EventClientBase {

    private static final String FORWARDING_SERVICE_COMMON_ADDR = "forward-event";
    private static final String EVENT_HEADER_FIELD = "headerJson";
    private static final String HEADER_VERSION_FIELD = "headerVersion";

    private final Vertx vertx;
    private final PrefixLookupManager prefixLookupManager;
    private final HeadersInternalRequestHeaderV2 header;
    private final ContextLogger logger;
    private final EventUtils utils;
    private final PropertiesUtils propertiesUtils = new PropertiesUtils();
    private final ErrorHandlingUtils errorUtils = new ErrorHandlingUtils();

    protected EventClientBase(Vertx vertx,
                              PrefixLookupManager prefixLookupManager,
                              HeadersInternalRequestHeaderV2 header,
                              ContextLogger logger) {

        this.vertx = vertx;
        this.prefixLookupManager = prefixLookupManager;
        this.header = header;
        this.logger = logger;
        this.utils = new EventUtils(vertx, logger);
    }

    protected Single<String> getAppName(String topic) {
        return Try.ofNullable(header)
                .map(HeadersInternalRequestHeaderV2::getContext)
                .map(HeaderContextV2::getAppName)
                .filter(StringUtils::isNotEmpty)
                .recover(e -> StringUtils.substringBefore(topic, ":"))
                .filter(StringUtils::isNotEmpty)
                .mapException(e -> new NotFoundException("Invalid topic, doesn't include appName"))
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    protected <T extends TLObject, V extends TLObject> Single<V> sendRx(String eventName,
                                                                        String appName,
                                                                        T data,
                                                                        Class<V> clazz) {
        return createEvent(eventName, appName, data)
                .flatMap(this::sendMsg)
                .flatMap(msg -> getBodyFromMessage(msg, clazz))
                .onErrorResumeNext(ex -> Single.error(mapException(ex, eventName, appName)));
    }

    protected Single<String> sendRx(String eventName, String appName, TLObject data) {
        return createEvent(eventName, appName, data)
                .flatMap(this::sendMsg)
                .flatMap(this::getBodyFromMessage)
                .onErrorResumeNext(ex -> Single.error(mapException(ex, eventName, appName)));
    }

    protected Single<String> sendRx(String eventName, String appName, String data) {
        return createEvent(eventName, appName, data)
                .flatMap(this::sendMsg)
                .flatMap(this::getBodyFromMessage)
                .onErrorResumeNext(ex -> Single.error(mapException(ex, eventName, appName)));
    }

    private Single<VertxEvent> createEvent(String topic, String appName, TLObject payload) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event: " + ex.getMessage()));
    }

    private Single<VertxEvent> createEvent(String topic, String appName, String payload) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event: " + ex.getMessage()));
    }

    private Single<Message<Object>> sendMsg(VertxEvent event) {
        JsonObject payload = Optional.ofNullable(event.payload()).orElse(new JsonObject());
        if (propertiesUtils.disableRouting()) {
            return vertx.eventBus()
                    .rxRequest(event.topic(), io.vertx.core.json.Json.encode(payload), event.deliveryOptions())
                    .doOnSuccess(ign -> logger.trace("Successfully handled event: {}", event.topic()))
                    .doOnError(e -> logger.error("Failed to handled event: {}", event.topic(), e));
        } else {
            // TODO Refactor event client to make it can be used for gateway
            if (event.prefix().startsWith(FORWARDING_SERVICE_COMMON_ADDR)) {
                return vertx.eventBus()
                        .rxRequest(event.prefix(), io.vertx.core.json.Json.encode(payload), event.deliveryOptions())
                        .doOnSuccess(ign -> logger.trace("Successfully handled event: {}", event.topic()))
                        .doOnError(e -> logger.error("Failed to handle event: {}", event.topic(), e));
            } else {
                return vertx.eventBus()
                        .rxRequest(event.prefix() + event.topic(),
                                io.vertx.core.json.Json.encode(payload), event.deliveryOptions())
                        .doOnSuccess(ign -> logger.trace("Successfully handled event: {}", event.topic()))
                        .doOnError(e -> logger.error("Failed to handle event: {}", event.topic(), e));
            }
        }
    }

    private Try<HeadersInternalResponseHeaderV2> transformExceptionOnError(HeadersInternalResponseHeaderV2 headers) {
        return Try.ofNullable(headers)
                .filter(h -> !h.getIsErr())
                .mapException(e -> errorUtils.convertHeaderToException(headers, logger));
    }

    private <T extends TLObject> Single<T> getBodyFromMessage(Message<Object> msg, Class<T> clazz) {
        return Json.decodeValue(msg.headers().get("headerJson"), HeadersInternalResponseHeaderV2.class)
                .flatMap(this::transformExceptionOnError)
                .flatMap(h -> Json.decodeValue(msg.body().toString(), clazz))
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private Single<String> getBodyFromMessage(Message<Object> msg) {
        return Json.decodeValue(msg.headers().get("headerJson"), HeadersInternalResponseHeaderV2.class)
                .flatMap(this::transformExceptionOnError)
                .map(h -> msg.body().toString())
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private DnpException mapException(Throwable ex, String eventName, String appName) {
        if (ex instanceof DnpException) {
            return (DnpException) ex;
        } else {
            String msg = "Failed to send event [" + eventName + "]";
            if (StringUtils.isNotEmpty(appName)) {
                msg += " to [" + appName + "]";
            }

            return new InternalServerErrorException(msg, ex);
        }
    }

    private Single<HeaderInfo> createHeaderInfo(String topic, String appName) {
        HeadersInternalRequestHeaderV2 eventHeader = utils.createHeaderV2(header, appName, topic);
        String decodedHeder = Json.encode(eventHeader).orElse("");
        logger.info("Decoded header: " + decodedHeder);
        return getPrefix(eventHeader)
                .map(prefix -> new HeaderInfo(eventHeader.getEventName(),
                        decodedHeder,
                        eventHeader.getHeaderVersion(),
                        eventHeader.getContext().getAppName(),
                        eventHeader.getContext().getOwnerId(),
                        prefix));
    }

    private Single<String> getPrefix(HeadersInternalRequestHeaderV2 headerV2) {
        if (propertiesUtils.disableRouting()) {
            return Single.just("");
        } else {
            logger.info(String.format("Looking up prefix [%s:%s:%s]", headerV2.getContext().getAppName(),
                    headerV2.getContext().getOwnerId(), headerV2.getEventName()));
            return prefixLookupManager
                    .getPrefix(headerV2.getContext().getAppName(),
                            headerV2.getContext().getOwnerId(),
                            headerV2.getEventName())
                    .doOnSuccess(prefix -> logger.info(String.format("prefix retrieved: [%s:%s:%s][%s]",
                            headerV2.getContext().getAppName(),
                            headerV2.getContext().getOwnerId(),
                            headerV2.getEventName(), prefix)));
        }
    }

    private Single<TopicAndDeliveryOptions> createDeliveryOptions(HeaderInfo header) {
        return Single.fromCallable(() -> {
            String topic = header.topic();
            String json = header.header();
            String prefix = header.prefix();
            var eventHeaders = io.vertx.reactivex.core.MultiMap.caseInsensitiveMultiMap()
                    .add(EVENT_HEADER_FIELD, json)
                    .add(HEADER_VERSION_FIELD, Long.toString(header.headerVersion()));
            DeliveryOptions options = new DeliveryOptions().setHeaders(eventHeaders.getDelegate());
            return new TopicAndDeliveryOptions(topic, prefix, options);
        });
    }
}
