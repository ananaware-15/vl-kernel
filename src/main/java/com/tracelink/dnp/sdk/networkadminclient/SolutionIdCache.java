package com.tracelink.dnp.sdk.networkadminclient;

import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.tracelink.dnp.utils.functional.Try;

import java.util.concurrent.TimeUnit;

public class SolutionIdCache {

    private static final SolutionIdCache INSTANCE = new SolutionIdCache();
    private static final String DELIMITER = ".";
    private static final long MAX_SIZE = 500;
    private static final long TIME_TO_LIVE = 10;

    private final LoadingCache<String, String> solutionIdCache;

    private SolutionIdCache() {
        solutionIdCache = CacheBuilder.newBuilder()
                                      .maximumSize(MAX_SIZE)
                                      .expireAfterWrite(TIME_TO_LIVE, TimeUnit.MINUTES)
                                      .recordStats()
                                      .build(new CacheLoader<String, String>() {
                                          @Override
                                          public String load(String key) throws Exception {
                                              // TODO replace with call to NAA
                                              return "12345";
                                          }
                                      });
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA if it is not present in the cache.
     *
     * @param appName           - App name
     * @param ownerId           - Owner ID
     * @param processNetworkId  - Process network ID
     * @return The solution ID
     */
    public static Try<String> getSolutionId(String appName, String ownerId, String processNetworkId) {
        String cacheKey = String.join(DELIMITER, appName, ownerId, processNetworkId);
        return Try.of(() -> INSTANCE.solutionIdCache.get(cacheKey)).recoverWith(ex -> Try.failure(ex.getCause()));
    }
}
