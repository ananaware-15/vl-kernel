/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.cache.Cache;
import com.google.common.cache.RemovalCause;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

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

    private volatile Cache<String, Pair<List<String>, List<String>>> presignedUrlFieldCache;
    private final AtomicLong cacheSizeLimit;
    private static final String PRESIGNED_URL_CACHE_SIZE_LIMIT = "presignedUrlCacheSizeLimit";
    private static final long PRESIGNED_URL_CACHE_SIZE_LIMIT_DEFAULT = 5000;

    private static MPFPayloadScanner instance;
    private final ContextLogger contextLogger;
    private final Counter cacheRemovalSizeCounter;
    private static final AtomicBoolean INITIALIZED = new AtomicBoolean(false);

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
        this.contextLogger = MessageUtils.createContextLogger(moduleContext, this.getClass().getName());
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
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        cacheRemovalSizeCounter = metricRegistry.counter(MPFPayloadScanner.class, "presignedurl.cache.removals",
                Pair.of("removal.cause", RemovalCause.SIZE.name()));
    }

    /**
     * Create cache with given maximum size
     *
     * @param cacheSizeLimit Max number of entries cache should hold
     * @return Cache with given size limit and 1 minute expiry
     */
    private Cache<String, Pair<List<String>, List<String>>> createCache(long cacheSizeLimit) {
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
     * Get all presignedUrl field names with non-blank values.
     * For nested fields, the parent field names will be concatenated with "."
     *
     * @param object    Object to get presignedUrl fields from.
     * @param parentKey Parent of object being processed.
     * @param logger    logger
     * @return List of presignedUrl fieldNames concatenated with the given parentKey for the given object.
     * @throws ExecutionException If an error occurs while scanning the payload for presignedUrl fields.
     */
    public List<String> findAllNonEmptyPresignedUrlFields(HashMap<String, Object> object, String parentKey,
                                                          ContextLogger logger) throws ExecutionException {
        Pair<List<String>, List<String>> presignedUrlAndNestedFields = presignedUrlFieldCache.get(parentKey, () ->
                searchObjectForPresignedUrlAndNestedFields(object, parentKey, logger));
        List<String> nonEmptyPresignedUrlFields = presignedUrlAndNestedFields.getLeft().stream()
                .filter(fieldName -> StringUtils.isNotBlank((String) object.get(fieldName)))
                .map(fieldName -> parentKey + CLASS_SEPARATOR + fieldName)
                .collect(Collectors.toList());
        AtomicReference<ExecutionException> caughtException = new AtomicReference<>(null);
        presignedUrlAndNestedFields.getRight().forEach(nestedFieldName -> {
            try {
                Object nestedFieldValue = object.get(nestedFieldName);
                if (nestedFieldValue instanceof HashMap) {
                    nonEmptyPresignedUrlFields.addAll(findAllNonEmptyPresignedUrlFields(
                            (HashMap<String, Object>) nestedFieldValue, parentKey + CLASS_SEPARATOR + nestedFieldName,
                            logger));
                } else {
                    logger.warn("Payload field {} was cached as a field containing an object, but instead is {}",
                            nestedFieldName, nestedFieldValue);
                }
            } catch (ExecutionException e) {
                if (Objects.nonNull(caughtException.get())) {
                    caughtException.get().addSuppressed(e);
                } else {
                    caughtException.set(e);
                }
            }
        });
        if (Objects.nonNull(caughtException.get())) {
            throw caughtException.get();
        }
        return nonEmptyPresignedUrlFields;
    }

    /**
     * Recursively search js object for presignedUrl fields and fields with nested objects containing presigned urls.
     *
     * @param object    Object being searched for
     * @param parentKey Key identifying the object being searched.
     * @param logger    logger
     * @return Pair of list of presignedUrl fields and list of fields containing nested objects presignedUrl fields
     */
    private Pair<List<String>, List<String>> searchObjectForPresignedUrlAndNestedFields(HashMap<String, Object> object,
                                                                                        String parentKey,
                                                                                        ContextLogger logger)
            throws ExecutionException {
        logger.debug(() -> parentKey + " not found in presigned URL cache.");
        List<String> urlFields = new ArrayList<>();
        List<String> nestedFields = new ArrayList<>();
        Pair<List<String>, List<String>> nestedFieldPresignedUrls;
        for (Map.Entry<String, Object> entry : object.entrySet()) {
            if (entry.getValue() instanceof HashMap) {
                String nestedParentKey = parentKey + CLASS_SEPARATOR + entry.getKey();
                nestedFieldPresignedUrls = presignedUrlFieldCache.get(nestedParentKey, () ->
                        searchObjectForPresignedUrlAndNestedFields((LinkedHashMap<String, Object>) entry.getValue(),
                                nestedParentKey, logger));
                if (CollectionUtils.isNotEmpty(nestedFieldPresignedUrls.getLeft())
                        || CollectionUtils.isNotEmpty(nestedFieldPresignedUrls.getRight())) {
                    // add field to list of nested objects if either has presignedUrl or nested fields
                    nestedFields.add(entry.getKey());
                }
            }
            Matcher matcher = PRESIGNEDURLNAMEPATTERN.matcher(entry.getKey().toLowerCase());
            if (matcher.find()) {
                urlFields.add(entry.getKey());
            }
        }
        return Pair.of(urlFields, nestedFields);
    }
}