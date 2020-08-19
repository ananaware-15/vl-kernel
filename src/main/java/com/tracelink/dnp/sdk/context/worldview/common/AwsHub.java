package com.tracelink.dnp.sdk.context.worldview.common;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.factory.ClientFactory;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class AwsHub {

    private static final Map<String, AwsHub> CONCURRENT_HUBMAP = Maps.newConcurrentMap();
    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;
    private final AwsClientsCache clientsCache;

    // supported client classes
    private static final List<Class<?>> SUPPORTED_CLASSES = Arrays.asList(
            S3Client.class,
            S3ClientRx.class,
            ElasticSearchClientRx.class
    );

    /**
     * AwsHub Constructor
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     */
    private AwsHub(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.contextLogger = contextLogger;
        // (cache size: 50, time to live: 60 minutes)
        this.clientsCache = new AwsClientsCache(50, 60, TimeUnit.MINUTES, SUPPORTED_CLASSES);
    }

    /**
     * Static Factory for AwsHub.
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return AwsHub. This is just a control container to manage AWS clients.
     */
    public static AwsHub getInstance(ContextLogger contextLogger, ModuleContext moduleContext) {
        String module = moduleContext.getModuleName();
        if (!CONCURRENT_HUBMAP.containsKey(module)) {
            CONCURRENT_HUBMAP.put(module, new AwsHub(contextLogger, moduleContext));
        }
        return CONCURRENT_HUBMAP.get(module);
    }

    /**
     * Returns S3ClientRx if exists in the clients
     * Creates, stores and returns S3ClientRx w/ preconfigured DnpContext attributes if it does not exists in cache
     *
     * @param eventHeaders eventHeaders
     * @param clientFactory Factory class that has details on how to build the client
     * @return AwsClient instance
     */
    public AwsClient getClient(EventHeaders eventHeaders, ClientFactory clientFactory) {
        // try to get from cache
        AwsClient clientFromCache = getClient(
                clientConfig.getRegion(),
                eventHeaders.dataSpace(),
                clientFactory.getClientClass());

        if (clientFromCache != null && clientFactory.getClientClass().isInstance(clientFromCache)) {
            return clientFromCache;
        } else {
            // if not found in cache, or not an instance of S3Client create a new one and add it to cache
            synchronized (clientsCache) {
                // try to get from cache again
                // (in case of any other thread has already put the client to the cache during synchronization)
                AwsClient clientFromCache2 =
                        getClient(
                                clientConfig.getRegion(),
                                eventHeaders.dataSpace(),
                                clientFactory.getClientClass());

                if (clientFromCache2 != null && clientFactory.getClientClass().isInstance(clientFromCache2)) {
                    return clientFromCache2;
                } else {
                    AwsClient awsClient = clientFactory.createClient(
                            eventHeaders,
                            clientConfig,
                            contextLogger);
                    clientsCache.putClient(clientConfig.getRegion(), eventHeaders.dataSpace(),
                            clientFactory.getClientClass(), awsClient);
                    return awsClient;
                }
            }
        }
    }

    /**
     * Get client from cache
     *
     * @param region    AwsRegion
     * @param dataspace Dataspace
     * @return Client instance
     */
    private AwsClient getClient(Region region, String dataspace, Class<?> clientClass) {
        // construct cache key -> region::dataspace::clientClass
        String key = String.format("%s::%s::%s", region, dataspace, clientClass.getName());

        // try to find client in cache
        AwsClient clientFromCache = clientsCache.getClient(key);
        if (clientFromCache != null) {
            if (clientClass.isInstance(clientFromCache)) {
                return (AwsClient) clientClass.cast(clientFromCache);
            } else {
                // found an invalid client instance, log and evict the client
                contextLogger.debug(String.format(
                        "Found invalid client instance in cache for key %s, expected instance of %s, but found %s",
                        key, clientClass, clientFromCache.getClass())
                );
                clientsCache.evictClientWithKey(key);
            }
        }
        return null;
    }
}
