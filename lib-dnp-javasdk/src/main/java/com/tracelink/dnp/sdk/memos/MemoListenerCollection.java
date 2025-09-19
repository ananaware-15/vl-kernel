package com.tracelink.dnp.sdk.memos;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import io.reactivex.Completable;
import org.redisson.api.RPatternTopicRx;
import org.redisson.api.RReliableTopicRx;

import java.io.Closeable;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class MemoListenerCollection implements Closeable {

    private final Map<String, RedisTopicInfo> redisListenerMap = Maps.newConcurrentMap();

    /**
     * Add a message listener to the collection.
     *
     * @param listener   - Message listener
     * @param redisTopic - Redis topic
     * @param listenerId - Redis listener ID
     * @return Memo listener ID
     */
    public String addListener(TLMessageListener<?> listener, RReliableTopicRx redisTopic, String listenerId) {
        String cacheId = uuid();
        var topicInfo = new RedisReliableTopicInfo(listener, redisTopic, listenerId);
        redisListenerMap.put(cacheId, topicInfo);
        return cacheId;
    }

    /**
     * Add a message listener to the collection.
     *
     * @param listener   - Message listener
     * @param redisTopic - Redis topic
     * @param listenerId - Redis listener ID
     * @return Memo listener ID
     */
    public String addListener(TLMessageListener<?> listener, RPatternTopicRx redisTopic, int listenerId) {
        String cacheId = uuid();
        var topicInfo = new RedisPatternTopicInfo(listener, redisTopic, listenerId);
        redisListenerMap.put(cacheId, topicInfo);
        return cacheId;
    }

    /**
     * Close and remove the topic listener.
     *
     * @param listenerId - Listener ID
     * @return Completable
     */
    public Completable removeListener(String listenerId) {
        var info = redisListenerMap.get(listenerId);
        if (info == null) {
            return Completable.error(new IllegalArgumentException("No listener found with ID: " + listenerId));
        }

        return info.close()
                .doOnComplete(() -> redisListenerMap.remove(listenerId));
    }

    /**
     * Close all topic listeners.
     */
    @Override
    public void close() {
        List<Completable> toClose = redisListenerMap.values().stream()
                .map(RedisTopicInfo::close)
                .collect(Collectors.toList());

        Completable.mergeDelayError(toClose)
                .doOnEvent(ex -> redisListenerMap.clear())
                .subscribe();
    }

    @VisibleForTesting
    Map<String, RedisTopicInfo> getRedisListenerMap() {
        return redisListenerMap;
    }
}
