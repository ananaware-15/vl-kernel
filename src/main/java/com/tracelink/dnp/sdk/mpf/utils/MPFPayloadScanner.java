/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.cache.TLCache;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import io.reactivex.Single;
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

    public static final String CLASS_SEPARATOR = ".";

    private Cache<String, Pair<List<String>, List<String>>> presignedUrlFieldCache;
    private ModuleContext moduleContext;
    private long cacheWeightLimit;
    private static final String PRESIGNED_URL_CACHE_WEIGHT_LIMIT = "presignedUrlCacheWeightLimit";
    private static final long PRESIGNED_URL_CACHE_WEIGHT_LIMIT_DEFAULT = 1024 * 1024 * 10; // 10 Mb
    private static final ContextLogger contextLogger = DnpLoggerFactory.builder().createLogger(MPFPayloadScanner.class);

    private static final MPFPayloadScanner INSTANCE = new MPFPayloadScanner();
    private volatile boolean initialized = false;

    /**
     * Get mpf paylaod scanner instance.
     *
     * @return Global mpf payload scanner instance
     */
    public static MPFPayloadScanner getInstance() {
        return INSTANCE;
    }

    /**
     * Initializes the mpf payload scanner instance
     */
    public synchronized void init(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        this.cacheWeightLimit = MapUtils.getLong(moduleContext.getConfigMap(), PRESIGNED_URL_CACHE_WEIGHT_LIMIT,
                PRESIGNED_URL_CACHE_WEIGHT_LIMIT_DEFAULT);
        if (!initialized) {
            this.presignedUrlFieldCache = getCache(10_000, 1, TimeUnit.MINUTES);
//            this.presignedUrlFieldCache = getExpiringWeightCache(cacheWeightLimit, 1, TimeUnit.MINUTES);
            initialized = true;
        }
    }


    private Cache<String, Pair<List<String>, List<String>>> getExpiringWeightCache(long maxWeight, long expireTime,
                                                                                   TimeUnit expireTimeUnit) {
        return CacheBuilder.newBuilder()
                .maximumWeight(maxWeight)
                .weigher((String key, Pair<List<String>, List<String>> value) ->
                        key.length() + getCacheListWeight(value.getLeft()) + getCacheListWeight(value.getRight()))
                .expireAfterWrite(expireTime, expireTimeUnit)
                .removalListener(removalNotification ->
                        contextLogger.info("Key {} was removed from presigned url cache due to cause {}",
                                removalNotification.getKey(), removalNotification.getCause())) // TODO make trace
                .build();
    }

    private int getCacheListWeight(List<String> cacheValueList) {
        return cacheValueList.stream().map(String::length).reduce(Integer::sum).orElse(0);
    }

    /**
     * Scan for presigned urls, copy, and update the payload.
     *
     * @param object                 Object to update
     * @param parentKey              Parent key of object being updated
     * @param destinationS3KeyPrefix S3 prefix where presignedUrls will be copied
     * @param mpfS3Helper            MPF S3 helper
     * @param mpfS3Client            MPF S3 client
     * @param logger                 logger
     * @return Object updated with the destination s3 location where presignedUrls have been copied.
     */
    private Single<HashMap<String, Object>> updatePresignedUrlFieldsInObject(HashMap<String, Object> object, String parentKey,
                                                                             String destinationS3KeyPrefix, String ownerId,
                                                                             MPFS3Helper mpfS3Helper, MPFS3Client mpfS3Client,
                                                                             ContextLogger logger) {
        return Single.fromCallable(() -> presignedUrlFieldCache.get(parentKey, () ->
                        searchObjectForPresignedUrlAndNestedFields(object, parentKey, logger)))
                .flatMap(presignedUrlAndNestedFields -> {
                    List<Single<Pair<String, Object>>> updatedFieldSingles =
                            presignedUrlAndNestedFields.getLeft().stream().map(fieldName -> {
                                String fieldValue = (String) object.get(fieldName);
                                logger.debug(() -> "Found a presignedUrl field named: " + fieldName + " with parentKey: " + parentKey);
                                return mpfS3Helper.copyPresignedUrlToMPFS3Location(fieldValue, parentKey, fieldName,
                                                ownerId, destinationS3KeyPrefix, mpfS3Client)
                                        .flatMap(updatedValue -> Single.just(Pair.of(fieldName, (Object) updatedValue)));
                            }).collect(Collectors.toList());
                    updatedFieldSingles.addAll(presignedUrlAndNestedFields.getRight().stream().map(fieldName -> {
                        Single<HashMap<String, Object>> updatedValueSingle =
                                updatePresignedUrlFieldsInObject((HashMap) object.get(fieldName),
                                        parentKey + CLASS_SEPARATOR + fieldName, destinationS3KeyPrefix,
                                        ownerId, mpfS3Helper, mpfS3Client, logger);
                        return updatedValueSingle
                                .flatMap(updatedValue -> Single.just(Pair.of(fieldName, (Object) updatedValue)));
                    }).collect(Collectors.toList()));
                    return Single.zip(updatedFieldSingles, updatedFieldList -> {
                        for (Pair<String, Object> updatedField : (Pair<String, Object>[]) updatedFieldList) {
                            object.put(updatedField.getKey(), updatedField.getValue());
                        }
                        return object;
                    });
                });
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
                nonEmptyPresignedUrlFields.addAll(findAllNonEmptyPresignedUrlFields((HashMap) object.get(nestedFieldName),
                        parentKey + CLASS_SEPARATOR + nestedFieldName, logger));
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
        long currentSize = presignedUrlFieldCache.size();
        long currentWeight = presignedUrlFieldCache.asMap().entrySet().stream().mapToLong(entrySet -> entrySet.getKey().length()
                + entrySet.getValue().getLeft().stream().map(String::length).reduce(0, Integer::sum)
                + entrySet.getValue().getRight().stream().map(String::length).reduce(0, Integer::sum))
                .reduce(Long::sum).orElse(0);
        if (currentWeight > cacheWeightLimit) {
            logger.warn("Presigned URL cache has exceeded {}", cacheWeightLimit);
        }
        logger.info("Current cache size {}, weight~{}", currentSize, currentWeight); // TODO Make debug/trace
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
        logger.info("Searching payload field {} for fields containing presigned URLs", parentKey);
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
                    // add field to list of nested objects if either has presignedUrl or nested field with one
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
