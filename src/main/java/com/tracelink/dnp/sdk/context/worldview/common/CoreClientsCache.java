package com.tracelink.dnp.sdk.context.worldview.common;

import com.google.common.cache.Cache;
import com.google.common.cache.RemovalListener;
import com.google.common.cache.RemovalNotification;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.cache.TLCache;
import io.reactivex.schedulers.Schedulers;
import io.vavr.control.Try;
import org.jetbrains.annotations.NotNull;
import software.amazon.awssdk.regions.Region;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class CoreClientsCache implements TLCache /*, RemovalListener<String, Object> */ {

    private final Cache<String, Object> cache;
    private final List<Class<?>> supportedClients;
    private final ContextLogger logger;

    /**
     * Constructor
     *
     * @param size             Cache size
     * @param time             Time to live (#of units)
     * @param timeUnit         Time to live unit
     * @param supportedClients List of supported clients
     * @param logger           Context logger
     */
    public CoreClientsCache(int size,
                            int time,
                            TimeUnit timeUnit,
                            List<Class<?>> supportedClients,
                            ContextLogger logger) {
        this.cache = getCache(size, time, timeUnit);
        this.supportedClients = supportedClients;
        this.logger = logger;
    }

    /**
     * Get client from cache
     *
     * @param key key
     * @param clientClass Client class
     * @param <T> Generic type for the client
     * @return client instance
     */
    public <T> T getClient(String key, Class<T> clientClass) {
        return clientClass.cast(cache.getIfPresent(key));
    }

    /**
     * Put client to cache
     *
     * @param region      AwsRegion
     * @param dataspace   Dataspace
     * @param clientClass Client class
     * @param genericClient   Generic client instance
     * @param <T> Generic type for the client
     */
    public <T> void putClient(Region region, String dataspace, Class<T> clientClass, T genericClient) {
        // construct cache key -> region::dataspace::clientClass
        String key = String.format("%s::%s::%s", region, dataspace, clientClass.getName());

        // check if the client is supported
        boolean isSupported = supportedClients.stream().anyMatch(cls -> cls.isInstance(genericClient));
        if (isSupported) {
            cache.put(key, genericClient);
        } else {
            String message = String.format("Only clients of type = %s are allowed", supportedClients);
            throw new IllegalArgumentException(message);
        }
    }

    /**
     * Evict client with key
     *
     * @param key hashKey
     */
    public void evictClientWithKey(String key) {
        cache.invalidate(key);
    }

    /**
     * Evict client by region
     *
     * @param region region
     * @return evictedKeys
     */
    public List<String> evictClientByRegion(Region region) {
        return evict(String.valueOf(region), 0);
    }

    /**
     * Evict client by Dataspace name
     *
     * @param dataspaceName dataspaceName
     * @return evictedKeys
     */
    public List<String> evictClientByDataspace(String dataspaceName) {
        return evict(dataspaceName, 1);
    }

    /**
     * Evict client by Class name
     *
     * @param clientClass clientClass
     * @return evictedKeys
     */
    public List<String> evictClientByClass(Class<?> clientClass) {
        return evict(clientClass.getName(), 2);
    }

    /**
     * Util function to evict a client
     *
     * @param cacheKey cacheKey used to store the client
     * @param index    index to match in cacheKey (Region -> 0, Dataspace -> 1, Class -> 2)
     * @return evictedKeys
     */
    private List<String> evict(String cacheKey, int index) {
        Set<String> keys = cache.asMap().keySet();
        List<String> evictedKeys = new ArrayList<>();
        for (String key : keys) {
            if (key.split("::")[index].equalsIgnoreCase(cacheKey)) {
                cache.invalidate(key);
                evictedKeys.add(key);
            }
        }
        return evictedKeys;
    }

/*    @Override
    public void onRemoval(@NotNull RemovalNotification<String, Object> notification) {
        Schedulers.io().scheduleDirect(
                () -> onRemoval(notification.getKey(), notification.getValue()),
                10, TimeUnit.MINUTES);
    }

    private void onRemoval(String key, Object client) {
        logger.debug("CoreClientsCache removing [{}]", key);

        String failMsg = "CoreClientsCache failed to close [" + key + "]";
        if (client instanceof Closeable) {
            Try.run(((Closeable) client)::close).onFailure(ex -> logger.warn(failMsg, ex));
        } else if (client instanceof AutoCloseable) {
            Try.run(((AutoCloseable) client)::close).onFailure(ex -> logger.warn(failMsg, ex));
        } else {
            Try.of(() -> client.getClass().getDeclaredMethod("close"))
                    .mapTry(method -> method.invoke(client))
                    .onSuccess(ign -> logger.info("CoreClientsCache closed [{}]", client.getClass().getName()))
                    .onFailure(ex -> logger.warn(failMsg, ex));
        }
    }*/
}
