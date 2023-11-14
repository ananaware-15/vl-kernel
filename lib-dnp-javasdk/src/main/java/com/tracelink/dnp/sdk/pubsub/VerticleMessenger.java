package com.tracelink.dnp.sdk.pubsub;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.pubsub.messages.MessageHelper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.functions.Action;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;

import java.io.Closeable;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.INITIAL_LP;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.LOGGER_OWNER_ID;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.STARTUP_DATASPACE;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.apache.commons.lang3.StringUtils.defaultIfEmpty;

/**
 * Class to facilitate asynchronous communication between components on the same Verticle.
 */
public class VerticleMessenger implements Closeable {

    @FunctionalInterface
    public interface SubscriptionCallback extends Function<JsonObject, Completable> {
    }

    private final Vertx vertx;
    private final String addressPrefix;
    private final Action subCompleteCallback;
    private final ContextLogger logger;
    private final Map<String, ConsumerInfo> consumerInfoMap = Maps.newConcurrentMap();

    /**
     * Construct VerticleMessenger.
     *
     * @param vertx         - Vertx instance
     * @param moduleContext - Module context
     */
    public VerticleMessenger(Vertx vertx, ModuleContext moduleContext) {
        this(vertx, moduleContext, Functions.EMPTY_ACTION);
    }

    /**
     * Construct VerticleMessenger.
     *
     * @param vertx               - Vertx instance
     * @param moduleContext       - Module context
     * @param subCompleteCallback - Subscription callback complete action (used by unit tests)
     */
    public VerticleMessenger(Vertx vertx, ModuleContext moduleContext, Action subCompleteCallback) {
        this.vertx = vertx;
        this.addressPrefix = String.format("%s.%s.%s.",
                defaultIfEmpty(moduleContext.getApplicationId(), DNP_RUNTIME_APP_NAME),
                defaultIfEmpty(moduleContext.getManifestId(), DNP_RUNTIME_MODULE_NAME),
                defaultIfEmpty(moduleContext.getModuleName(), "kernel"));
        this.subCompleteCallback = subCompleteCallback;
        this.logger = Utils.createLogger(STARTUP_DATASPACE, "local-pubsub", LOGGER_OWNER_ID,
                getClass(), INITIAL_LP, moduleContext);
    }

    /**
     * Close the VerticleMessenger.
     */
    @Override
    public void close() {
        consumerInfoMap.values().forEach(ConsumerInfo::close);
        consumerInfoMap.clear();
    }

    /**
     * Subscribe to a topic.
     *
     * @param topic    - Topic to subscribe to
     * @param callback - Callback that is invoked when data is received on the topic
     * @return Subscription ID
     */
    public String subscribe(VerticleTopic topic, SubscriptionCallback callback) {
        String address = getAddressForTopic(topic);
        MessageConsumer<String> consumer = vertx.eventBus().localConsumer(address, msg -> Single.just(msg)
                .observeOn(Schedulers.io())
                .map(Message::body)
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .flatMapCompletable(callback::apply)
                .doOnComplete(subCompleteCallback)
                .doOnError(ex -> logger.error("User callback failed", ex))
                .subscribe());

        ConsumerInfo consumerInfo = new ConsumerInfo(consumer);
        consumerInfoMap.put(consumerInfo.getId(), consumerInfo);
        logger.debug("Subscribed to [{}] : [{}]", address, consumerInfo.getId());
        return consumerInfo.getId();
    }

    /**
     * Cancel the subscription.
     *
     * @param subscriptionId - Subscription ID
     * @return True if the subscription was removed; false if it was not found
     */
    public boolean unsubscribe(String subscriptionId) {
        logger.debug("Unsubscribe [{}]", subscriptionId);
        return Try.ofNullable(subscriptionId)
                .mapNullable(consumerInfoMap::remove)
                .onSuccess(ConsumerInfo::close)
                .map(info -> true)
                .orElse(false);
    }

    /**
     * Publish to a topic.
     *
     * @param topic - Topic to publish to
     * @param data  - Data message to send to the topic
     */
    public void publish(VerticleTopic topic, JsonObject data) {
        Objects.requireNonNull(topic);
        Objects.requireNonNull(data);

        String address = getAddressForTopic(topic);
        String message = MessageHelper.setSequenceNumberNext(address, data).toString();
        DeliveryOptions deliveryOptions = new DeliveryOptions().setLocalOnly(true);
        vertx.eventBus().publish(address, message, deliveryOptions);
        logger.info(() -> String.format("Published to [%s]: %s", address, data));
    }

    private String getAddressForTopic(VerticleTopic topic) {
        return addressPrefix + topic.name();
    }

    private static class ConsumerInfo {
        private final String id = uuid();
        private final MessageConsumer<String> messageConsumer;

        ConsumerInfo(MessageConsumer<String> messageConsumer) {
            this.messageConsumer = messageConsumer;
        }

        public String getId() {
            return id;
        }

        public void close() {
            Try.run(messageConsumer::unregister);
        }
    }
}
