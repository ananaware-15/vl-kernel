package com.tracelink.dnp.sdk.context.solution;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheStats;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.api.util.CommonUtil.checkDnpExceptionTransient;

public class SolutionIdCache {

    private static final SolutionIdCache INSTANCE = new SolutionIdCache();
    private static final String DELIMITER = ".";
    private static final long MAX_SIZE = 2000;
    private static final long TIME_TO_LIVE = 5;


    private final Cache<String, String> solutionIdCache;

    private SolutionIdCache() {
        solutionIdCache = CacheBuilder.newBuilder()
                .maximumSize(MAX_SIZE)
                .expireAfterWrite(TIME_TO_LIVE, TimeUnit.MINUTES)
                .recordStats()
                .build();
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via non-RX call) if it is not present in the cache.
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param processNetworkId - Process Network ID
     * @param eventClient      - Non-RX Event Client
     * @param logger           - Context logger
     * @return The Solution ID
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            EventClient eventClient,
                                            ContextLogger logger) {
        if (PropertiesUtils.isLocal()) {
            return Try.success(PropertiesUtils.getLocalSolutionId());
        } else {
            String cacheKey = generateCacheKey(appName, ownerId, processNetworkId);
            return Try.ofNullable(INSTANCE.solutionIdCache.getIfPresent(cacheKey))
                    .recoverWith(ex -> NetworkAdminClient.getSolutionId(appName, ownerId, eventClient, logger)
                            .onSuccess(id -> INSTANCE.solutionIdCache.put(cacheKey, id))
                            .recoverWith(exception -> {
                                if (exception instanceof BadRequestException) {
                                    var emptySolutionId = StringUtils.EMPTY;
                                    INSTANCE.solutionIdCache.put(cacheKey, emptySolutionId);
                                    return Try.success(emptySolutionId);
                                }
                                return Try.failure(exception);
                            })
                    );
        }
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via RX call) if it is not present in the cache.
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param processNetworkId - Process Network ID
     * @param eventClientRx    - RX Event Client
     * @param logger           - Context logger
     * @return The Solution ID
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(PropertiesUtils.getLocalSolutionId());
        } else {
            String cacheKey = generateCacheKey(appName, ownerId, processNetworkId);
            return Maybe.just(cacheKey)
                    .flatMap(key -> Maybe.fromCallable(() -> INSTANCE.solutionIdCache.getIfPresent(key)))
                    .switchIfEmpty(NetworkAdminClient.getSolutionId(appName, ownerId, eventClientRx, logger)
                            .doOnSuccess(id -> INSTANCE.solutionIdCache.put(cacheKey, id))
                            .onErrorResumeNext(exception -> {
                                if (exception instanceof BadRequestException) {
                                    var emptySolutionId = StringUtils.EMPTY;
                                    INSTANCE.solutionIdCache.put(cacheKey, emptySolutionId);
                                    return Single.just(emptySolutionId);
                                }
                                return Single.error(exception);
                            })
                    );
        }
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via non-RX call) if it is not present in the cache.
     *
     * @param serviceId   - Service Id
     * @param eventClient - Non-RX Event Client
     * @param logger      - Context logger
     * @return The Solution ID
     */
    public static Try<String> getSolutionIdForServiceId(String serviceId,
                                                        EventClient eventClient,
                                                        ContextLogger logger
    ) {
        if (PropertiesUtils.isLocal()) {
            return Try.success(PropertiesUtils.getLocalSolutionId());
        } else {
            return Try.ofNullable(INSTANCE.solutionIdCache.getIfPresent(serviceId))
                    .recoverWith(ex -> NetworkAdminClient.getSolutionIdUsingServiceId(serviceId, eventClient, logger)
                            .onSuccess(id -> INSTANCE.solutionIdCache.put(serviceId, id)));
        }
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via RX call) if it is not present in the cache.
     *
     * @param serviceId     - Service Id
     * @param eventClientRx - RX Event Client
     * @param logger        - Context logger
     * @return The Solution ID
     */
    public static Single<String> getSolutionIdForServiceId(String serviceId,
                                                           EventClientRx eventClientRx,
                                                           ContextLogger logger
    ) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(PropertiesUtils.getLocalSolutionId());
        } else {
            return Maybe.just(serviceId)
                    .flatMap(key -> Maybe.fromCallable(() -> INSTANCE.solutionIdCache.getIfPresent(serviceId)))
                    .switchIfEmpty(NetworkAdminClient.getSolutionIdUsingServiceId(serviceId, eventClientRx, logger)
                            .doOnSuccess(id -> INSTANCE.solutionIdCache.put(serviceId, id)));
        }
    }


    static CacheStats getStats() {
        return INSTANCE.solutionIdCache.stats();
    }

    static long getSize() {
        return INSTANCE.solutionIdCache.size();
    }

    static void clear() {
        INSTANCE.solutionIdCache.invalidateAll();
    }

    private static String generateCacheKey(String appName, String ownerId, String processNetworkId) {
        return String.join(DELIMITER, appName, ownerId, processNetworkId);
    }
}