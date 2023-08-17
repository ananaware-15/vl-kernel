package com.tracelink.dnp.sdk.pubsub;

import com.google.common.collect.ListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimaps;
import com.tracelink.dnp.sdk.pubsub.messages.MessageHelper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.io.Closeable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.function.Function;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * Class to facilitate asynchronous communication between components on the same Verticle.
 */
public class VerticleMessenger implements Closeable {

    @FunctionalInterface
    public interface SubscriptionCallback extends Function<JsonObject, Completable> {
    }

    private final ListMultimap<VerticleTopic, SubscriptionInfo> subscriptionTable;
    private final BlockingDeque<PublishInfo> publishQueue;
    private volatile boolean sendInProgress = false;

    /**
     * Construct VerticleMessenger.
     */
    public VerticleMessenger() {
        ListMultimap<VerticleTopic, SubscriptionInfo> table =
                Multimaps.newListMultimap(Maps.newHashMap(), Lists::newArrayList);
        subscriptionTable = Multimaps.synchronizedListMultimap(table);

        publishQueue = new LinkedBlockingDeque<>();
        new Thread(this::processQueueWorker, "VerticleMessenger-" + hashCode()).start();
    }

    @Override
    public void close() {
        // Add a stop message to the queue
        publishQueue.offer(PublishInfo.STOP);
        subscriptionTable.clear();
    }

    /**
     * Subscribe to a topic.
     *
     * @param topic    - Topic to subscribe to
     * @param callback - Callback that is invoked when data is received on the topic
     * @return Subscription ID
     */
    public String subscribe(VerticleTopic topic, SubscriptionCallback callback) {
        SubscriptionInfo subscriptionInfo = new SubscriptionInfo(topic, callback);
        subscriptionTable.put(topic, subscriptionInfo);
        return subscriptionInfo.id;
    }

    /**
     * Cancel the subscription.
     *
     * @param subscriptionId - Subscription ID
     * @return True if the subscription was removed; false if it was not found
     */
    public boolean unsubscribe(String subscriptionId) {
        return Lists.newArrayList(subscriptionTable.values()).stream()
                .filter(Objects::nonNull)
                .filter(info -> info.id.equals(subscriptionId))
                .findFirst()
                .map(sub -> subscriptionTable.remove(sub.topic, sub))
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
        PublishInfo publishInfo = new PublishInfo(topic, MessageHelper.setPublishTimestampNow(data));
        try {
            publishQueue.putLast(publishInfo);
        } catch (InterruptedException e) {
            // Ignore, should never happen (queue should never fill)
        }
    }

    /**
     * Wait for the publish queue to drain.
     * Used by unit tests only.
     */
    public void waitForPublish() {
        boolean done;
        do {
            done = publishQueue.isEmpty();
            Try.run(() -> Thread.sleep(250));
            done = done && !sendInProgress;
        } while (!done);
    }

    private void processQueueWorker() {
        boolean running = true;
        while (running) {
            try {
                PublishInfo publishInfo = publishQueue.takeFirst();
                if (PublishInfo.STOP.equals(publishInfo)) {
                    running = false;
                } else {
                    sendInProgress = true;
                    doPublish(publishInfo);
                    sendInProgress = false;
                }
            } catch (InterruptedException e) {
                running = false;
            }
        }
    }

    private void doPublish(PublishInfo publishInfo) {
        List<SubscriptionInfo> subs = Optional.ofNullable(subscriptionTable.get(publishInfo.topic))
                .map(Lists::newArrayList)
                .orElse(Lists.newArrayList());

        if (CollectionUtils.isNotEmpty(subs)) {
            Observable.fromIterable(subs)
                    .map(SubscriptionInfo::getCallback)
                    .flatMapCompletable(sub -> sub.apply(publishInfo.data)
                            .onErrorComplete()
                            .subscribeOn(Schedulers.io()))
                    .onErrorComplete()
                    .blockingAwait();
        }
    }

    private static class SubscriptionInfo {

        private final String id = uuid();
        private final VerticleTopic topic;
        private final SubscriptionCallback callback;

        SubscriptionInfo(VerticleTopic topic, SubscriptionCallback callback) {
            this.topic = topic;
            this.callback = callback;
        }

        public SubscriptionCallback getCallback() {
            return callback;
        }
    }

    private static class PublishInfo {
        private final VerticleTopic topic;
        private final JsonObject data;

        static final PublishInfo STOP = new PublishInfo(null, null);

        PublishInfo(VerticleTopic topic, JsonObject data) {
            this.topic = topic;
            this.data = data;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }

            if (!(other instanceof PublishInfo)) {
                return false;
            }

            PublishInfo that = (PublishInfo) other;
            return new EqualsBuilder()
                    .append(topic, that.topic)
                    .append(data, that.data)
                    .isEquals();
        }

        @Override
        public int hashCode() {
            return new HashCodeBuilder(17, 37)
                    .append(topic)
                    .append(data)
                    .toHashCode();
        }
    }
}
