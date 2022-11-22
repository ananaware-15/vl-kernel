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
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
    private final Counter cacheSizeCounter;
    private final Timer scanPresignedUrlsTimer;
    private final Timer loadCacheItemTimer;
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
     * For nested fields, the parent field names will be concatenated with "|"
     *
     * @param object    Object to get presignedUrl fields from.
     * @param parentKey Parent of object being processed.
     * @param logger    logger
     * @return List of presignedUrl fieldNames concatenated with the given parentKey for the given object.
     */
    public List<String> findAllNonBlankPresignedUrlFields(Map<String, Object> object, String parentKey,
                                                          ContextLogger logger) {
        Timer.Sample sample = Timer.start();
        List<String> fields = searchObjectForPresignedUrlFields(object, parentKey, logger).getLeft();
        sample.stop(scanPresignedUrlsTimer);
        return fields;
    }

    /**
     * Recursively search object for presignedUrl fields and fields with nested objects containing presigned urls.
     *
     * @param object    Object being searched for
     * @param parentKey Key identifying the object being searched.
     * @param logger    logger
     * @return Pair of list of non blank presignedUrl fields and flag of whether it contains any presigned url fields.
     */
    private Pair<List<String>, Boolean> searchObjectForPresignedUrlFields(Map<String, Object> object,
                                                                          String parentKey,
                                                                          ContextLogger logger) {
        Pair<List<String>, Boolean> nonEmptyPresignedUrlFieldsAndContainsUrlFields;
        Pair<List<String>, List<String>> cacheValue = presignedUrlFieldCache.getIfPresent(parentKey);
        if (Objects.nonNull(cacheValue)) {
            List<String> urlFields = cacheValue.getLeft();
            List<String> nestedFields = cacheValue.getRight();
            nonEmptyPresignedUrlFieldsAndContainsUrlFields =
                    Pair.of(getNonBlankPresignedUrlFields(object, parentKey, urlFields, nestedFields, logger),
                            CollectionUtils.isNotEmpty(urlFields) || CollectionUtils.isNotEmpty(nestedFields));
        } else {
            Timer.Sample sample = Timer.start();
            nonEmptyPresignedUrlFieldsAndContainsUrlFields =
                    loadCacheAndGetNonBlankPresignedUrlFields(object, parentKey, logger);
            sample.stop(loadCacheItemTimer);
        }
        return nonEmptyPresignedUrlFieldsAndContainsUrlFields;
    }

    /**
     * Get non-blank presignedUrl fields for an object given cache-provided list of url and nested fields to check.
     *
     * @param object       Object to get presigned url fields for
     * @param parentKey    Key identifying this object
     * @param urlFields    Cache-provided list of field names suffixed with presignedUrl to check if value is present
     * @param nestedFields Cache-provided list of fields with nested objects to get non-empty presigned url fields from
     * @param logger       logger
     * @return List of presignedUrl field paths with non-blank values.
     */
    private List<String> getNonBlankPresignedUrlFields(Map<String, Object> object, String parentKey,
                                                       List<String> urlFields, List<String> nestedFields,
                                                       ContextLogger logger) {
        List<String> nonEmptyPresignedUrlFields = urlFields.stream()
                .filter(fieldName -> StringUtils.isNotBlank((String) object.get(fieldName)))
                .map(fieldName -> getPresignedUrlFieldPath(parentKey, fieldName))
                .collect(Collectors.toList());
        nestedFields.forEach(nestedFieldName -> {
            Object nestedFieldValue = object.get(nestedFieldName);
            if (nestedFieldValue instanceof HashMap) {
                nonEmptyPresignedUrlFields.addAll(searchObjectForPresignedUrlFields(
                        (Map<String, Object>) nestedFieldValue, parentKey + CLASS_SEPARATOR + nestedFieldName,
                        logger).getLeft());
            } else {
                logger.warn("Payload field {} was cached as a field containing an object, but instead is {}",
                        nestedFieldName, nestedFieldValue);
            }
        });
        return nonEmptyPresignedUrlFields;
    }

    /**
     * Populate presigned url cache value for this key and get its non-blank presigned url fields
     *
     * @param object    Object to get non-blank presigned url fields of.
     * @param parentKey Key of cache to populate and which identifies this object.
     * @param logger    logger
     * @return Pair of non-blank presigned url fields and flag of whether this object contains any presigned url fields
     */
    private Pair<List<String>, Boolean> loadCacheAndGetNonBlankPresignedUrlFields(
            Map<String, Object> object, String parentKey, ContextLogger logger) {
        logger.debug(() -> parentKey + " not found in pre-signed url cache.");
        Pair<List<String>, Boolean> nestedSearchResult;
        List<String> nonEmptyPresignedUrlFields = new ArrayList<>();
        List<String> urlFields = new ArrayList<>();
        List<String> nestedFields = new ArrayList<>();
        for (Map.Entry<String, Object> entry : object.entrySet()) {
            if (entry.getValue() instanceof HashMap) {
                nestedSearchResult = searchObjectForPresignedUrlFields((Map<String, Object>) entry.getValue(),
                        parentKey + CLASS_SEPARATOR + entry.getKey(), logger);
                nonEmptyPresignedUrlFields.addAll(nestedSearchResult.getLeft());
                if (nestedSearchResult.getRight()) {
                    // add field to list of nested objects
                    nestedFields.add(entry.getKey());
                }
            }
            Matcher matcher = PRESIGNEDURLNAMEPATTERN.matcher(entry.getKey().toLowerCase());
            if (matcher.find()) {
                urlFields.add(entry.getKey());
                if (StringUtils.isNotBlank((String) entry.getValue())) {
                    nonEmptyPresignedUrlFields.add(getPresignedUrlFieldPath(parentKey, entry.getKey()));
                }
            }
        }
        presignedUrlFieldCache.put(parentKey, Pair.of(urlFields, nestedFields));
        cacheSizeCounter.increment();
        return Pair.of(nonEmptyPresignedUrlFields, CollectionUtils.isNotEmpty(urlFields)
                || CollectionUtils.isNotEmpty(nestedFields));
    }

    /**
     * Get field path to identify presignedUrl suffixed field with non-blank value
     *
     * @param parentKey Key of object containing presigned url field
     * @param fieldName Field name suffixed with presignedUrl to get field path for.
     * @return Field path, separated by "|" to identify a pre-signed url field.
     */
    private String getPresignedUrlFieldPath(String parentKey, String fieldName) {
        return String.format("%s%s%s", parentKey, CLASS_SEPARATOR, fieldName);
    }
}