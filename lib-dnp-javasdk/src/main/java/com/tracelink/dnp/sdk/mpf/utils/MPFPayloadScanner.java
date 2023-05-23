/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.cache.Cache;
import com.google.common.cache.RemovalCause;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev3.ActionAttributeAuditInfoTypeDef;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreeresponsev3.MetadataManagerGetModelObjectTreeResponseV3;
import com.tracelink.dnp.pojos.metadatamanager.getmodelobjecttreev3.MetadataManagerGetModelObjectTreeV3;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.lock.DistributedLockClientProviderImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

/**
 * Class to scan MPF message payloads for presignedUrl fields and cache the path to any such field found
 * <p>
 * Created 13OCT2022
 *
 * @author jpowell
 */
public class MPFPayloadScanner implements TLCache {
    private static final Pattern PRESIGNEDURLNAMEPATTERN = Pattern
            .compile("s*presignedurl$", Pattern.CASE_INSENSITIVE);
    public static final String CLASS_SEPARATOR = "|";

    private volatile Cache<String, List<String>> presignedUrlFieldCache;
    private final DistributedLockClientProviderImpl lockClientProvider = new DistributedLockClientProviderImpl();
    private final AtomicLong cacheSizeLimit;
    private static final String PRESIGNED_URL_CACHE_SIZE_LIMIT = "presignedUrlCacheSizeLimit";
    private static final long PRESIGNED_URL_CACHE_SIZE_LIMIT_DEFAULT = 5000;

    private static MPFPayloadScanner instance;
    private final ContextLogger contextLogger;
    private final Counter cacheRemovalSizeCounter;
    private final Counter cacheSizeCounter;
    private final Timer scanPresignedUrlsTimer;
    private final Timer loadCacheItemTimer;
    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);
    private static final String APP_NAME = "metadata-manager";
    private static final String SMDM_APP_NAME = "secondary-metadata-manager";
    private static final String GET_MODEL_OBJECT_TREE_EVENT = APP_NAME + ":get-model-object-tree:v3";

    /**
     * Get mpf paylaod scanner instance.
     *
     * @return Global mpf payload scanner instance
     */
    public static MPFPayloadScanner getInstance() {
        if (!INITIALIZED.get()) {
            throw new IllegalStateException("MPFPayloadScanner not initialized");
        }
        return instance;
    }

    /**
     * Initializes the mpf payload scanner instance
     *
     * @param moduleContext Module context
     */
    public static synchronized void init(ModuleContext moduleContext) {
        if (!INITIALIZED.getAndSet(true)) {
            instance = new MPFPayloadScanner(moduleContext);
        }
    }

    /**
     * Private constructor for creating MPF Payload Scanner.
     * Should be retrieved using getInstance() after calling init() to initialize.
     *
     * @param moduleContext module context
     */
    private MPFPayloadScanner(ModuleContext moduleContext) {
        this.contextLogger = MessageUtils.createContextLogger(null, this.getClass().getName());
        // TODO TLNK-65519 Move cacheSizeLimit to kernel configuration settings and remove moduleContext from singleton.
        this.cacheSizeLimit = new AtomicLong(MapUtils.getLong(moduleContext.getConfigMap(),
                PRESIGNED_URL_CACHE_SIZE_LIMIT, PRESIGNED_URL_CACHE_SIZE_LIMIT_DEFAULT));
        this.presignedUrlFieldCache = createCache(cacheSizeLimit.get());
        ModuleConfigMonitor.register(moduleContext, configMap ->
                Completable.fromAction(() -> {
                    long newCacheSizeLimit = MapUtils.getLong(moduleContext.getConfigMap(),
                            PRESIGNED_URL_CACHE_SIZE_LIMIT, PRESIGNED_URL_CACHE_SIZE_LIMIT_DEFAULT);
                    if (cacheSizeLimit.getAndSet(newCacheSizeLimit) != newCacheSizeLimit) {
                        recreateCache(newCacheSizeLimit);
                    }
                }));
        MetricRegistry metricRegistry = new MetricRegistry();
        cacheRemovalSizeCounter = metricRegistry.counter("presignedurl.cache.removals",
                Pair.of("removal.cause", RemovalCause.SIZE.name()));
        cacheSizeCounter = metricRegistry.counter("presignedurl.cache.add");
        scanPresignedUrlsTimer = metricRegistry.timer("presignedurl.scan");
        loadCacheItemTimer = metricRegistry.timer("presignedurl.cache.load");
    }

    /**
     * Create cache with given maximum size
     *
     * @param cacheSizeLimit Max number of entries cache should hold
     * @return Cache with given size limit and 1 minute expiry
     */
    private Cache<String, List<String>> createCache(long cacheSizeLimit) {
        return getCache(cacheSizeLimit, 1, TimeUnit.MINUTES,
                removalNotification -> {
                    if (removalNotification.getCause().equals(RemovalCause.SIZE)) {
                        cacheRemovalSizeCounter.increment();
                        contextLogger.warn("PresignedUrl cache size of {} entries has been exceeded. Consider "
                                        + "increasing the cache size using the app config {} to reduce the impact "
                                        + "on performance. If the cache size is increased, the app's memory "
                                        + "allocation may also need to be increased to accommodate the larger "
                                        + "cache",
                                cacheSizeLimit, PRESIGNED_URL_CACHE_SIZE_LIMIT);
                    }
                });
    }

    /**
     * Create a new cache with the given size limit and clear out the old cache.
     *
     * @param newCacheSizeLimit Max number of entries new cache should hold
     */
    private void recreateCache(long newCacheSizeLimit) {
        contextLogger.info("Re-creating presignedUrl cache with new size limit {}", newCacheSizeLimit);
        this.presignedUrlFieldCache.invalidateAll();
        this.presignedUrlFieldCache.cleanUp();
        this.presignedUrlFieldCache = createCache(newCacheSizeLimit);
    }

    /**
     * Retrieve a list of pre-signed URL fields for a given schema using an Rx eventClient.
     * Will attempt to read from cache first and then makes a call to SMDM to retrieve and traverse the schema
     * on cache miss.
     *
     * @param eventClient       EventClientHolder
     * @param payloadSchemaName Schema Name of payload object
     * @return Single list of payload fields
     */
    public Single<List<String>> getPreSignedUrlFields(EventClientHolder eventClient, String payloadSchemaName) {
        return Single.fromCallable(Timer::start).flatMap(sample -> {
            List<String> fields = presignedUrlFieldCache.getIfPresent(payloadSchemaName);
            return getPreSignedUrlFields(eventClient, payloadSchemaName, fields)
                    .doOnEvent((val, err) -> sample.stop(scanPresignedUrlsTimer))
                    .onErrorResumeNext(err -> handleGetFieldsError(err, payloadSchemaName));
        });
    }


    /**
     * Determine if cache entry is null. If it is null, send get model object tree event to retrieve payload fields,
     * else return the list.
     *
     * @param eventClient       Event Client Holder
     * @param payloadSchemaName Payload Schema Name
     * @param fields            List of fields returned from cache
     * @return Single list of pre-signed URL field paths
     */
    private Single<List<String>> getPreSignedUrlFields(EventClientHolder eventClient, String payloadSchemaName,
                                                       List<String> fields) {
        return Single.fromCallable(() -> Objects.isNull(fields))
                .flatMap(isNull -> {
                    if (isNull) {
                        return getObjectAndPopulateCache(eventClient, payloadSchemaName);
                    } else {
                        return Single.just(fields);
                    }
                });
    }

    /**
     * Swallow error from Retrieving/caching and return empty list.
     *
     * @param err               Throwable error
     * @param payloadSchemaName Payload Schema Name
     * @return Single of empty list
     */
    private Single<List<String>> handleGetFieldsError(Throwable err, String payloadSchemaName) {
        return Single.fromCallable(() -> {
            contextLogger.error("Error retrieving and caching pre-signed URL fields for payload: "
                    + payloadSchemaName + ". No pre-signed URLs will be copied", err);
            return Collections.emptyList();
        });
    }

    /**
     * Get the object model tree from MDM/SMDM and then populate the cache. Use synchronized to prevent multiple threads
     * getting a cache miss for a payloadSchemaName and all sending a request to SMDM
     *
     * @param eventClient       Event Client Holder
     * @param payloadSchemaName Schema Name of payload object
     * @return Single list of payload fields
     */
    private Single<List<String>> getObjectAndPopulateCache(EventClientHolder eventClient, String payloadSchemaName) {
        return Single.just(payloadSchemaName)
                .flatMap(schema -> {
                    List<String> fields = presignedUrlFieldCache.getIfPresent(payloadSchemaName);
                    if (Objects.isNull(fields)) {
                        return lockClientProvider.getClient().acquireLocalLockSingle(payloadSchemaName, 10000,
                                        TimeUnit.MILLISECONDS)
                                .flatMap(lock -> {
                                    contextLogger.info("Acquired lock");
                                    List<String> retrievedFields = presignedUrlFieldCache
                                            .getIfPresent(payloadSchemaName);
                                    contextLogger.info("Fields from cache are " + fields);
                                    System.out.println("Cache: " + presignedUrlFieldCache.size());
                                    if (Objects.nonNull(retrievedFields)) {
                                        lock.release();
                                        return Single.just(retrievedFields);
                                    }
                                    Timer.Sample sample = Timer.start();
                                    return sendGetModelObjectTreeEvent(eventClient,
                                            getRequestPayload(payloadSchemaName),
                                            getAppName())
                                            .doOnSuccess(res -> contextLogger.info("Response received "))
                                            .map(response -> populateCache(payloadSchemaName, response.getAttributes()))
                                            .doOnEvent((val, err) -> {
                                                //sendLockMap.remove(payloadSchemaName);
                                                lock.release();
                                                sample.stop(loadCacheItemTimer);
                                            });
                                });
                    } else {
                        return Single.just(fields);
                    }
                });
    }

    /**
     * Get app name to send get-model-object-tree event based on the environment.
     *
     * @return MDM app name if olympus env, else SMDM app name
     */
    private static String getAppName() {
        return EnvironmentUtils.getNamespace().startsWith("olym") ? APP_NAME : SMDM_APP_NAME;
    }

    /**
     * Build the request object to send get model object tree event.
     *
     * @param payloadSchemaName Payload Schema Name
     * @return MetadataManagerGetModelObjectTreeV3 request object
     */
    private MetadataManagerGetModelObjectTreeV3 getRequestPayload(String payloadSchemaName) {
        MetadataManagerGetModelObjectTreeV3 request = new MetadataManagerGetModelObjectTreeV3()
                    .withResponseType(MetadataManagerGetModelObjectTreeV3.ResponseType.COMPLETE)
                    .withSchemaId(payloadSchemaName);
        return request;
    }

    /**
     * Send event to MDM/SMDM to get model object tree using an Rx EventClient.
     *
     * @param eventClient   EventClientHolder
     * @param request       Event request
     * @param appName       App name
     * @return Single of event response
     */
    private Single<MetadataManagerGetModelObjectTreeResponseV3>
            sendGetModelObjectTreeEvent(EventClientHolder eventClient, MetadataManagerGetModelObjectTreeV3 request,
                                String appName) {
        contextLogger.info("Calling SMDM for schema {}", request.getSchemaId());
        return Single.fromCallable(eventClient::clientExists)
                .flatMap(clientExists -> {
                    contextLogger.info("Calling SMDM for payload schema {}", request.getSchemaId());
                    if (!clientExists) {
                        return Single.error(new IllegalArgumentException("EventClientHolder does not contain an "
                                + "instantiated event client"));
                    } else if (eventClient.rxClientExists()) {
                        return eventClient.getEventClientRx().get().send(GET_MODEL_OBJECT_TREE_EVENT, appName, request,
                                MetadataManagerGetModelObjectTreeResponseV3.class);
                    } else {
                        return eventClient.getEventClient().get().send(GET_MODEL_OBJECT_TREE_EVENT, appName, request,
                                MetadataManagerGetModelObjectTreeResponseV3.class).toSingle();
                    }
                });
    }

    /**
     * Traverse the object model tree to discover pre-signed URL fields and populate the cache.
     *
     * @param payloadSchemaName Schema Name of payload object
     * @param attributes        List of pre-signed URL attributes associated with the schema
     * @return Single list of payload fields
     */
    private List<String> populateCache(String payloadSchemaName, List<ActionAttributeAuditInfoTypeDef> attributes) {
        List<String> urlPaths = new ArrayList<>();
        traversModeledObject(attributes, "", urlPaths);
        presignedUrlFieldCache.put(payloadSchemaName, urlPaths);
        cacheSizeCounter.increment();
        return urlPaths;
    }

    /**
     * Recursively traverse the object model tree to discover pre-signed URL fields.
     *
     * @param attributes    List of pre-signed URL attributes associated with the schema
     * @param path          Current path to attributes
     * @param urlPaths      List of paths to the pre-signed URL fields
     */
    private void traversModeledObject(List<ActionAttributeAuditInfoTypeDef> attributes, String path,
                                      List<String> urlPaths) {
        attributes.forEach(attribute -> {
            if (attribute.getTypedef() != null) {
                traversModeledObject(attribute.getTypedef().getAttributes(), path + attribute.getName()
                                + CLASS_SEPARATOR, urlPaths);
            } else if (PRESIGNEDURLNAMEPATTERN.matcher(attribute.getName().toLowerCase()).find()) {
                urlPaths.add(path + attribute.getName());
            }
        });
    }
}