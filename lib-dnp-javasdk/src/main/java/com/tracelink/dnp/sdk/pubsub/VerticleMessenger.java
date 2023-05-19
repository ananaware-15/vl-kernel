package com.tracelink.dnp.sdk.pubsub;

import com.google.common.collect.ListMultimap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimaps;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;

import java.io.Closeable;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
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

    /**
     * Construct VerticleMessenger.
     */
    public VerticleMessenger() {
        ListMultimap<VerticleTopic, SubscriptionInfo> table =
                Multimaps.newListMultimap(Maps.newHashMap(), Lists::newArrayList);
        subscriptionTable = Multimaps.synchronizedListMultimap(table);
    }

    @Override
    public void close() {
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
        List<SubscriptionInfo> subs = Optional.ofNullable(subscriptionTable.get(topic))
                .map(Lists::newArrayList)
                .orElse(Lists.newArrayList());

        if (CollectionUtils.isNotEmpty(subs)) {
            Observable.fromIterable(subs)
                    .map(SubscriptionInfo::getCallback)
                    .flatMapCompletable(sub -> sub.apply(data))
                    .onErrorComplete()
                    .subscribeOn(Schedulers.io())
                    .subscribe();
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
}
