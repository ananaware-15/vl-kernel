package com.tracelink.dnp.sdk.context.worldview.common;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class AwsHub {

    private static final Map<String, AwsHub> CONCURRENT_HUBMAP = Maps.newConcurrentMap();

    private final Vertx vertx;
    private final AwsClientConfiguration clientConfig;
    private final ContextLogger contextLogger;
    private final AwsClientsCache clientsCache;

    // supported client classes
    private static final List<Class<?>> SUPPORTED_CLASSES = Arrays.asList(
            S3Client.class,
            S3ClientRx.class
    );

    /**
     * AwsHub Constructor
     *
     * @param vertx         Vertx instance
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     */
    private AwsHub(Vertx vertx, ContextLogger contextLogger, ModuleContext moduleContext) {
        this.vertx = vertx;
        this.clientConfig = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.contextLogger = contextLogger;
        // (cache size: 50, time to live: 60 minutes)
        this.clientsCache = new AwsClientsCache(50, 60, TimeUnit.MINUTES, SUPPORTED_CLASSES);
    }

    /**
     * Static Factory for AwsHub.
     *
     * @param vertx         Vertx instance
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context
     * @return AwsHub. This is just a control container to manage AWS clients.
     */
    public static AwsHub getInstance(Vertx vertx, ContextLogger contextLogger, ModuleContext moduleContext) {
        String module = moduleContext.getModuleName();
        if (!CONCURRENT_HUBMAP.containsKey(module)) {
            CONCURRENT_HUBMAP.put(module, new AwsHub(vertx, contextLogger, moduleContext));
        }
        return CONCURRENT_HUBMAP.get(module);
    }

    /**
     * Returns S3Client if exists in the clients
     * Creates, stores and returns S3Client w/ preconfigured DnpContext attributes if it does not exists in cache
     *
     * @param eventHeaders eventHeaders
     * @return S3Client instance
     * @throws InternalServerErrorException if schemas for the app is not found
     */
    public S3Client getS3Client(EventHeaders eventHeaders) throws Exception {
        // try to get from cache
        AwsClient s3ClientFromCache = getClient(clientConfig.getRegion(), eventHeaders.dataSpace(), S3Client.class);
        if (s3ClientFromCache != null && s3ClientFromCache instanceof S3Client) {
            return (S3Client) s3ClientFromCache;
        } else {
            // if not found in cache, or not an instance of S3Client create a new one and add it to cache
            synchronized (clientsCache) {
                // try to get from cache again
                // (in case of any other thread has already put the client to the cache during synchronization)
                AwsClient s3ClientFromCache2 =
                        getClient(clientConfig.getRegion(), eventHeaders.dataSpace(), S3Client.class);
                if (s3ClientFromCache2 != null && s3ClientFromCache2 instanceof S3Client) {
                    return (S3Client) s3ClientFromCache2;
                } else {

                    // init aws s3 client
                    software.amazon.awssdk.services.s3.S3Client awsS3Client =
                            software.amazon.awssdk.services.s3.S3Client.builder()
                                    .credentialsProvider(clientConfig.getCredentialsProvider())
                                    .overrideConfiguration(clientConfig.getClientOverrides())
                                    .region(clientConfig.getRegion())
                                    .build();

                    // init aws s3 async client
                    software.amazon.awssdk.services.s3.S3AsyncClient awsS3AsyncClient = S3AsyncClient.builder()
                            .credentialsProvider(clientConfig.getCredentialsProvider())
                            .overrideConfiguration(clientConfig.getClientOverrides())
                            .region(clientConfig.getRegion())
                            .build();

                    // init s3 metric registry
                    S3MetricRegistry s3MetricRegistry =
                            new S3MetricRegistry(S3ClientImpl.class, eventHeaders.appName());

                    // get schemas
                    List<String> appSchemas;
                    try {
                        appSchemas = new ArrayList<>(getSchemasForApp(eventHeaders.appName()).values());
                    } catch (Exception e) {
                        contextLogger.error(
                                String.format("Unable to fetch schemas for app: %s, "
                                        + "hence cannot initialize S3Client", eventHeaders.appName()));
                        throw e;
                    }

                    // create worldview s3 client instance
                    S3Client s3Client;
                    try {
                        s3Client = new S3ClientImpl(
                                eventHeaders,
                                clientConfig,
                                awsS3Client,
                                awsS3AsyncClient,
                                appSchemas,
                                s3MetricRegistry,
                                contextLogger);
                    } catch (Exception e) {
                        contextLogger.error(
                                String.format("Unable to create s3Client instance for app: %s, ",
                                        eventHeaders.appName()));
                        throw e;
                    }


                    // add the client to the cache
                    clientsCache.putClient(clientConfig.getRegion(), eventHeaders.dataSpace(),
                            S3Client.class, s3Client);

                    return s3Client;
                }
            }
        }
    }

    /**
     * Returns S3ClientRx if exists in the clients
     * Creates, stores and returns S3ClientRx w/ preconfigured DnpContext attributes if it does not exists in cache
     *
     * @param eventHeaders eventHeaders
     * @return S3ClientRx instance
     * @throws InternalServerErrorException if schemas for the app is not found
     */
    public S3ClientRx getS3ClientRx(EventHeaders eventHeaders) throws InternalServerErrorException {
        // try to get from cache
        AwsClient s3ClientRxFromCache =
                getClient(clientConfig.getRegion(), eventHeaders.dataSpace(), S3ClientRx.class);
        if (s3ClientRxFromCache != null && s3ClientRxFromCache instanceof S3ClientRx) {
            return (S3ClientRx) s3ClientRxFromCache;
        } else {
            // if not found in cache, or not an instance of S3ClientRx create a new one and add it to cache
            synchronized (clientsCache) {
                // try to get from cache again
                // (in case of any other thread has already put the client to the cache during synchronization)
                AwsClient s3ClientRxFromCache2 =
                        getClient(clientConfig.getRegion(), eventHeaders.dataSpace(), S3ClientRx.class);
                if (s3ClientRxFromCache2 != null && s3ClientRxFromCache2 instanceof S3ClientRx) {
                    return (S3ClientRx) s3ClientRxFromCache2;
                } else {

                    // init aws s3 client
                    software.amazon.awssdk.services.s3.S3Client awsS3Client =
                            software.amazon.awssdk.services.s3.S3Client.builder()
                                    .credentialsProvider(clientConfig.getCredentialsProvider())
                                    .overrideConfiguration(clientConfig.getClientOverrides())
                                    .region(clientConfig.getRegion())
                                    .build();

                    // init aws s3 async client
                    software.amazon.awssdk.services.s3.S3AsyncClient awsS3AsyncClient = S3AsyncClient.builder()
                            .credentialsProvider(clientConfig.getCredentialsProvider())
                            .overrideConfiguration(clientConfig.getClientOverrides())
                            .region(clientConfig.getRegion())
                            .build();

                    // init s3 metric registry
                    S3MetricRegistry s3MetricRegistry =
                            new S3MetricRegistry(S3ClientRxImpl.class, eventHeaders.appName());

                    // get schemas
                    Map<String, String> appSchemas;
                    try {
                        appSchemas = getSchemasForApp(eventHeaders.appName());
                    } catch (Exception e) {
                        contextLogger.error(
                                String.format("Unable to fetch schemas for app: %s, "
                                        + "hence cannot initialize S3Client", eventHeaders.appName()));
                        throw e;
                    }

                    // create worldview s3 client rx instance
                    S3ClientRx s3ClientRx = new S3ClientRxImpl(
                            eventHeaders,
                            clientConfig,
                            awsS3Client,
                            awsS3AsyncClient,
                            appSchemas,
                            s3MetricRegistry,
                            contextLogger);

                    // add the client to the cache
                    clientsCache.putClient(clientConfig.getRegion(), eventHeaders.dataSpace(),
                            S3ClientRx.class, s3ClientRx);

                    return s3ClientRx;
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

    /**
     * @param appName Application name
     * @return Schemas
     * @throws InternalServerErrorException If unable to fetch schemas for the app
     */
    private Map<String, String> getSchemasForApp(String appName) throws InternalServerErrorException {
        // try to get schemas from SchemasRepo
        try {
            return SchemasRepo
                    .getInstance(this.vertx, contextLogger)
                    .getSchemasForApp(appName).blockingGet();
        } catch (Exception e) {
            contextLogger.info(String.format("Unable to fetch schemas for application: %s", appName));
            throw new InternalServerErrorException(
                    String.format("Unable to fetch schemas for application: %s", appName), e);
        }
    }
}
