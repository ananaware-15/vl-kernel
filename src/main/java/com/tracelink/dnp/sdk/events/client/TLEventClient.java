package com.tracelink.dnp.sdk.events.client;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.GatewayTimeoutException;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.events.client.models.HeaderInfo;
import com.tracelink.dnp.sdk.events.client.models.TopicAndDeliveryOptions;
import com.tracelink.dnp.sdk.events.client.models.VertxEvent;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.metrics.EventBusMetrics;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Optional;

public class TLEventClient implements Events {

    private static final String FORWARDING_SERVICE_COMMON_ADDR = "forward-event";
    private static final String EVENT_HEADER_FIELD = "headerJson";
    private static final String HEADER_VERSION_FIELD = "headerVersion";

    // TODO Handling Routing Logic

    // TODO Distributed Tracing

    private Vertx vertx;

    //private JaegerTracer tracer;
    private PrefixLookupManager prefixLookupManager;
    //private CircuitBreaker circuitBreaker;
    private EventUtils utils;
    private PropertiesUtils propertiesUtils = new PropertiesUtils();
    private HeadersInternalRequestHeaderV2 header;
    private ContextLogger contextLogger;
    private final ErrorHandlingUtils errorUtils = new ErrorHandlingUtils();

    /**
     * Constructor for TLEventClient
     * @param builder                 - builder
     * @param prefixLookupManager   - pass the prefix lookup manager
     * @param header                - The event header
     * @param logger                - the context logger
     */
    public TLEventClient(DnpContextBuilder builder, PrefixLookupManager prefixLookupManager,
            HeadersInternalRequestHeaderV2 header, ContextLogger logger) {
        this.vertx = builder.getVertx();
        //this.tracer = tracer;
        this.prefixLookupManager = prefixLookupManager;
        this.header = header;
        this.contextLogger = logger;
        this.utils = new EventUtils(builder, logger);

    }

    @Override
    public <T extends TLObject> T send(String topic, Context context,
                                       TLObject data, Class<T> clazz) throws HttpCodedException {
        var sendSingle = getAppName(topic)
                .toSingle()
                .flatMap(appName -> sendRx(topic, appName, context, data, clazz))
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, getAppName(topic).orElse("unknown"))));

        return Try.of(sendSingle::blockingGet)
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public <T extends TLObject> T send(String topic, String appName, Context context, TLObject data, Class<T> clazz)
            throws HttpCodedException {

        var sendSingle = sendRx(topic, appName, context, data, clazz)
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, appName)));

        return Try.of(sendSingle::blockingGet)
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public Optional<String> send(String topic, Context context,
                                 String serializedRequest) throws HttpCodedException {
        var sendSingle = getAppName(topic)
                .toSingle()
                .flatMap(appName -> sendRx(topic, appName, context, serializedRequest))
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, getAppName(topic).orElse("unknown"))));

        return Try.of(sendSingle::blockingGet)
                .map(Optional::ofNullable)
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public Optional<String> send(String topic, String appName, Context context, String serializedRequest)
            throws HttpCodedException {

        var sendSingle = sendRx(topic, appName, context, serializedRequest)
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, appName)));

        return Try.of(sendSingle::blockingGet)
                .map(Optional::ofNullable)
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public Optional<String> send(String topic, Context context,
                                 TLObject data) throws HttpCodedException {
        var sendSingle = getAppName(topic)
                .toSingle()
                .flatMap(appName -> sendRx(topic, appName, context, data))
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, getAppName(topic).orElse("unknown"))));

        return Try.of(sendSingle::blockingGet)
                .map(Optional::ofNullable)
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public Optional<String> send(String topic, String appName, Context context, TLObject data)
            throws HttpCodedException {

        return Try.of(() -> sendRx(topic, appName, context, data).blockingGet())
                .map(Optional::ofNullable)
                .orElseThrow(e -> new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, e));
    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String topic,Context context, TLObject data, Class<T> clazz) {
        return getAppName(topic)
                .toSingle()
                .flatMap(appName -> sendRx(topic, appName, context, data, clazz))
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, getAppName(topic).orElse("unknown"))));
    }

    @Override
    public Single<String> sendRx(String topic, Context context, TLObject data) {
        return getAppName(topic)
                .toSingle()
                .flatMap(appName -> sendRx(topic, appName, context, data))
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, getAppName(topic).orElse("unknown"))));
    }

    @Override
    public Single<String> sendRx(String topic, String appName, Context context, TLObject data) {
        return createEvent(topic, appName, data)
                .flatMap(this::sendMsg)
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, appName)));
    }

    @Override
    public Single<String> sendRx(String topic, String appName, Context context, String data) {
        return createEvent(topic, appName, data)
                .flatMap(this::sendMsg)
                .onErrorResumeNext(ex -> Single.error(mapException(ex, topic, appName)));
    }

    @Override
    public <T extends TLObject> Single<T> sendRx(String topic, String appName, Context context, TLObject data,
                                                 Class<T> clazz) {
        return createEvent(topic, appName, data)
                .flatMap(this::sendMsg)
                .flatMap(resp -> Json.decodeValue(resp, clazz).toSingle());
    }

    private Single<String> sendMsg(VertxEvent event) {
        JsonObject payload = Optional.ofNullable(event.payload()).orElse(new JsonObject());
        contextLogger.trace("Send message [" + event.topic() + "]");
        contextLogger.trace("Send payload [" + payload + "]");
        contextLogger.trace("Send headers [" + event.deliveryOptions().getHeaders() + "]");
        BiFunction<Throwable, Integer, Pair<Throwable, Integer>> zip = (ex, retryCount) -> {
            contextLogger.debug("Failure response count:{} ex:{}", retryCount, ex.getClass().getSimpleName());
            if (retryCount >= EnvironmentUtils.getEventRetries()) {
                throw new TooManyRetriesException(ex);
            }
            return Pair.of(ex, retryCount);
        };

        if (propertiesUtils.disableRouting()) {
            return sendEvent(event.topic(), payload, event)
                    .retryWhen(errors ->
                            errors
                                    .zipWith(Flowable.range(1, EnvironmentUtils.getEventRetries()), zip)
                                    .flatMap(pair -> {
                                        if (pair.getLeft() instanceof ServiceTemporaryUnavailableException) {
                                            return Flowable.just("");
                                        } else {
                                            return Flowable.<String>error(pair.getLeft());
                                        }
                                    })

                    );
        } else {
            // TODO Refactor event client to make it can be used for gateway
            if (event.prefix().startsWith(FORWARDING_SERVICE_COMMON_ADDR)) {
                return sendEvent(event.prefix(), payload, event)
                        .retryWhen(errors ->
                                errors
                                        .zipWith(Flowable.range(1, EnvironmentUtils.getEventRetries()), zip)
                                        .flatMap(pair -> {
                                            if (pair.getLeft() instanceof ServiceTemporaryUnavailableException) {
                                                return Flowable.just("");
                                            } else {
                                                return Flowable.<String>error(pair.getLeft());
                                            }
                                        })

                        );
            } else {
                return sendEvent(event.prefix() + event.topic(), payload, event)
                        .retryWhen(errors ->
                                errors
                                        .zipWith(Flowable.range(1, EnvironmentUtils.getEventRetries()), zip)
                                        .flatMap(pair -> {
                                            if (pair.getLeft() instanceof ServiceTemporaryUnavailableException) {
                                                String metricAppName;
                                                if (propertiesUtils.disableRouting()) {
                                                    metricAppName = event.topic().split(":")[0];
                                                } else {
                                                    metricAppName = event.prefix().replace(":", ".");
                                                }
                                                metricAppName.replace("-", "");

                                                EventBusMetrics.getInstance()
                                                        .countRetry(metricAppName, pair.getRight());
                                                return Flowable.just("");
                                            } else {
                                                return Flowable.<String>error(pair.getLeft());
                                            }
                                        })

                        );
            }
        }
    }

    private Single<String> sendEvent(String eventTopic, JsonObject payload, VertxEvent event) {
        return vertx.eventBus()
                .rxRequest(eventTopic, io.vertx.core.json.Json.encode(payload), event.deliveryOptions())
                .flatMap(this::getBodyFromMessage)
                .doOnSuccess(ign -> contextLogger.trace("Successfully handled event: " + event.topic()))
                .doOnError(e -> contextLogger.trace("Failed to handle event: " + event.topic(), e));
    }

    private Try<String> getAppName(String topic) {
        return Try.ofNullable(header)
                .map(HeadersInternalRequestHeaderV2::getContext)
                .map(HeaderContextV2::getAppName)
                .filter(StringUtils::isNotEmpty)
                .recover(e -> StringUtils.substringBefore(topic, ":"))
                .filter(StringUtils::isNotEmpty)
                .mapException(e -> new HttpCodedException(HandlerErrorCode._404_NOT_FOUND,
                        "Invalid topic, doesn't include appName"));
    }

    private Try<HeadersInternalResponseHeaderV2> transformExceptionOnError(HeadersInternalResponseHeaderV2 headers) {
        return Try.ofNullable(headers)
                .filter(h -> !h.getIsErr())
                .mapException(e -> errorUtils.convertHeaderToException(headers, contextLogger));
    }

    private Single<String> getBodyFromMessage(Message<Object> msg) {
        return Json.decodeValue(msg.getDelegate().headers().get("headerJson"), HeadersInternalResponseHeaderV2.class)
                .flatMap(this::transformExceptionOnError)
                .map(h -> msg.body().toString())
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private Single<VertxEvent> createEvent(String topic, String appName, TLObject payload) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> contextLogger.debug("Successfully created VertxEvent for:"
                        + vertxEvent.prefix() + " " + vertxEvent.topic()))
                .doOnError(ex -> contextLogger.error("Failed to create event: " + ex.getMessage()));
    }

    private Single<VertxEvent> createEvent(String topic, String appName, String payload) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> contextLogger.debug("Successfully created VertxEvent for:"
                        + vertxEvent.prefix() + " " + vertxEvent.topic()))
                .doOnError(ex -> contextLogger.error("Failed to create event: " + ex.getMessage()));
    }

    private Single<HeaderInfo> createHeaderInfo(String topic, String appName) {
        HeadersInternalRequestHeaderV2 eventHeader = utils.createHeaderV2(header, appName, topic);
        String decodedHeder = Json.encode(eventHeader).orElse("");
        contextLogger.trace("Decoded header: " + decodedHeder);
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
            contextLogger.trace(String.format("Looking up prefix [%s:%s:%s]", headerV2.getContext().getAppName(),
                    headerV2.getContext().getOwnerId(), headerV2.getEventName()));
            return prefixLookupManager
                    .getPrefix(headerV2.getContext().getAppName(),
                            headerV2.getContext().getOwnerId(),
                            headerV2.getEventName())
                    .doOnSuccess(prefix -> {
                        contextLogger.trace(String.format("prefix retrieved: [%s:%s:%s][%s]",
                                headerV2.getContext().getAppName(), headerV2.getContext().getOwnerId(),
                                headerV2.getEventName(), prefix));
                    });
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

    private DnpException mapException(Throwable ex, String eventName, String appName) {
        if (ex instanceof DnpException) {
            return (DnpException) ex;
        } else if (ex instanceof ReplyException) {
            var replyException = (ReplyException) ex;
            switch (replyException.failureType()) {
                case TIMEOUT: {
                    var splitMsg = replyException.getMessage().split("\\. ");
                    var details = splitMsg[1].split(", repliedAddress: ");
                    var msg = String.format("[%s] %s", details[1], splitMsg[0]);
                    return new GatewayTimeoutException(msg);
                }
                case NO_HANDLERS: {
                    return new NotFoundException(replyException.getMessage());

                }
                case RECIPIENT_FAILURE:
                default:
                    return new BadRequestException(ex.getMessage(), ex);
            }
        } else if (ex instanceof TooManyRetriesException) {
            return new ServiceTemporaryUnavailableException(ex.getMessage(), ex);
        } else {
            String msg = "Failed to send event [" + eventName + "]";
            if (StringUtils.isNotEmpty(appName)) {
                msg += " to [" + appName + "]";
            }

            return new InternalServerErrorException(msg, ex);
        }
    }

}