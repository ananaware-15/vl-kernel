package com.tracelink.dnp.sdk.context.solution;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheStats;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.sdk.featureflags.FeatureFlagClientImpl;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;

import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.BASE_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.CUSTOMER_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.NO_SOLUTION_FOUND;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.FAILED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.IN_PROGRESS;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.NOS_GET_SOLUTION_ID_FALLBACK;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;


public class SolutionIdCache {

    private static final SolutionIdCache INSTANCE = new SolutionIdCache();
    private static final String DELIMITER = ".";
    private static final long MAX_SIZE = 2000;
    private static final long TIME_TO_LIVE = 5;
    private static FeatureFlagClientImpl featureFlagClient;
    private static Headers headers;


    private final Cache<String, String> solutionIdCache;

    private SolutionIdCache() {
        solutionIdCache = CacheBuilder.newBuilder()
                .maximumSize(MAX_SIZE)
                .expireAfterWrite(TIME_TO_LIVE, TimeUnit.MINUTES)
                .recordStats()
                .build();
    }

    public static void initialize(Headers headers1, FeatureFlagClientImpl featureFlagClient1) {
        headers = headers1;
        featureFlagClient = featureFlagClient1;
    }

    /**
     * Get the solution id by appName and owner or by processNetwork id
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param processNetworkId - Process Network ID
     * @param eventClient      - Non-RX Event Client
     * @param logger           - Context logger
     * @return The solution id
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            EventClient eventClient,
                                            ContextLogger logger) {
        return getSolutionId(appName, ownerId, processNetworkId, "", eventClient, logger);
    }

    /**
     * Get the solution id by appName and owner or by processNetwork id
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param processNetworkId - Process Network ID
     * @param eventClientRx    - RX Event Client
     * @param logger           - Context logger
     * @return The solution id
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger) {
        return getSolutionId(appName, ownerId, processNetworkId, "", eventClientRx, logger);
    }

    /**
     * Get the solution id by service id
     * @param serviceId     - Service Id
     * @param eventClientRx - RX Event Client
     * @param logger        - Context Logger
     * @return The solution id
     */
    public static Single<String> getSolutionId(String serviceId,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger) {
        return getSolutionId("", "", "", serviceId, eventClientRx, logger);
    }

    /**
     * Get the solution id by service id
     * @param serviceId     - Service Id
     * @param eventClient   - Non-RX Event Client
     * @param logger        - Context Logger
     * @return The solution id
     */
    public static Try<String> getSolutionId(String serviceId,
                                            EventClient eventClient,
                                            ContextLogger logger) {
        return getSolutionId("", "", "", serviceId, eventClient, logger);
    }

    /**
     * Retrieve the Solution ID from the local cache, if it is not present in the cache.
     * then try from Redis,  if it is not present in redis
     * AND if feature flag is true, then fall back on NAA (via non-RX call)
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param processNetworkId - Process Network ID
     * @param serviceId        - Service Id
     * @param eventClient      - Non-RX Event Client
     * @param logger           - Context logger
     * @return The Solution ID
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            String serviceId,
                                            EventClient eventClient,
                                            ContextLogger logger) {
        if (PropertiesUtils.isLocal()) {
            return Try.success(PropertiesUtils.getLocalSolutionId());
        } else {
            String dataspace = headers.event().dataSpace();
            String generatedCacheKey = null;
            try {
                generatedCacheKey = generateCacheKey(appName, ownerId, processNetworkId, serviceId);
            } catch (BadRequestException e) {
                return Try.failure(e);
            }
            // If we have not returned the error above, set the cache key as it should be
            // effectively final if being used in lambda
            String cacheKey = generatedCacheKey;
            AtomicBoolean cacheMiss = new AtomicBoolean(false);
            return Try.ofNullable(INSTANCE.solutionIdCache.getIfPresent(cacheKey))
                    // Once we add the Try version of the below I think this will work
                    // try and get the solution id from redis
                    .recoverWith(ex -> {
                        cacheMiss.set(true);
                        return ScheduledRxUtils.tryFromSingle(
                                getSolutionIdFromRedis(logger, eventClient, dataspace, serviceId,
                                        processNetworkId, appName, ownerId).toSingle()
                                        .onErrorResumeNext(err -> handleRedisError(err, logger, dataspace))
                                        .toMaybe()
                                        .flatMap(solutionId -> validateSolutionId(logger,eventClient, appName,
                                                ownerId, serviceId, solutionId)).toSingle());
                    })
                    .onSuccess(id -> {
                        // We only want to write the solution id if there was a cache miss
                        // and this is a new solution id because it went into the recoverWith
                        // In the case this was a cache hit do nothing, as the cache entry will expire in 5 minutes
                        if (cacheMiss.get()) {
                            INSTANCE.solutionIdCache.put(cacheKey, id);
                        }
                    });
        }
    }

    /**
     * Retrieve the Solution ID from the local cache, if it is not present in the cache.
     * then try from Redis,  if it is not present in redis
     * AND if feature flag is true, then fall back on NAA (via RX call)
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param processNetworkId - Process Network ID
     * @param serviceId        - Service ID
     * @param eventClientRx    - RX Event Client
     * @param logger           - Context logger
     * @return The Solution ID
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               String serviceId,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(PropertiesUtils.getLocalSolutionId());
        } else {
            String dataspace = headers.event().dataSpace();
            String generatedCacheKey = null;
            try {
                generatedCacheKey = generateCacheKey(appName, ownerId, processNetworkId, serviceId);
            } catch (BadRequestException e) {
                return Single.error(e);
            }
            // If we have not returned the error above, set the cache key as it should be
            // effectively final if being used in lambda
            String cacheKey = generatedCacheKey;
            AtomicBoolean cacheMiss = new AtomicBoolean(false);
            return Maybe.just(cacheKey)
                    .flatMap(key -> Maybe.fromCallable(() -> INSTANCE.solutionIdCache.getIfPresent(key)))
                    .switchIfEmpty(
                            getSolutionIdFromRedis(logger, eventClientRx, dataspace, serviceId,
                                    processNetworkId, appName, ownerId)
                                    .onErrorResumeNext(ex -> handleRedisError(ex, logger, dataspace))
                                    .toMaybe()
                                    .flatMap(solutionId -> validateSolutionId(logger, eventClientRx, appName,
                                            ownerId, serviceId, solutionId))
                                    .map(solutionId -> {
                                        cacheMiss.set(true);
                                        return solutionId;
                                    }))
                    .doOnSuccess(id -> {
                        // We only want to write the solution id if there was a cache miss
                        // and this is a new solution id because it went into the switchIfEmpty
                        // In the case this was a cache hit do nothing, as the cache entry will expire in 5 minutes
                        if (cacheMiss.get()) {
                            INSTANCE.solutionIdCache.put(cacheKey, id);
                        }
                    })
                    .toSingle();
        }
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via RX call) if it is not present in the cache.
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param eventClientRx    - RX Event Client
     * @param logger           - Context logger
     * @return The Solution ID
     */
    private static Single<String> getSolutionIdNOS(String appName,
                                                  String ownerId,
                                                  String serviceId,
                                                  EventClientRx eventClientRx,
                                                  ContextLogger logger) {

        // If we have a service id, then get the solution id by using getSolutionIdUsingServiceId
        // Otherwise, get the solution id by using getSolutionId (which uses appNAme and ownerId)
        var getSolutionIdFromNOS =
                (isEmpty(serviceId)) ? NetworkAdminClient.getSolutionId(appName, ownerId, eventClientRx, logger)
                        : NetworkAdminClient.getSolutionIdUsingServiceId(serviceId, eventClientRx, logger);


        return getSolutionIdFromNOS
                .onErrorResumeNext(exception -> {
                    // All errors that NOS gets during its handling are mapped to a SolutionIdLookupException.
                    // Therefore if the exception we get back from NOS is a SolutionIdLookupException
                    // then that means NOS processed the request but couldnt get a solution id
                    // So we should negatively cache this as it is extremely likley not a transient error
                    // And we should return back an empty solution id
                    if (exception instanceof SolutionIdLookupException) {
                        return Single.just(EMPTY);
                    }
                    // Otherwise, this could be that NOS is down. So return the error
                    return Single.error(exception);
                });
    }

    /**
     * Retrieve the Solution ID from the local cache, or NAA (via non-RX call) if it is not present in the cache.
     *
     * @param appName          - App Name
     * @param ownerId          - Owner ID
     * @param serviceId        - Service ID
     * @param eventClient      - Non-RX Event Client
     * @param logger           - Context logger
     * @return The Solution ID
     */
    private static Try<String> getSolutionIdNOS(String appName,
                                               String ownerId,
                                               String serviceId,
                                               EventClient eventClient,
                                               ContextLogger logger) {
        // If we have both the appName and OwnerId, then get the solution id by using getSolutionId
        // Otherwise, we have the service id so get the solution id by using getSolutionIdUsingServiceId
        var getSolutionIdFromNOS =
                (isNotEmpty(appName) && isNotEmpty(ownerId))
                        ? NetworkAdminClient.getSolutionId(appName, ownerId, eventClient, logger)
                        : NetworkAdminClient.getSolutionIdUsingServiceId(serviceId, eventClient, logger);

        return getSolutionIdFromNOS
                .recoverWith(exception -> {
                    // All errors that NOS gets during its handling are mapped to a SolutionIdLookupException.
                    // Therefore if the exception we get back from NOS is a SolutionIdLookupException
                    // then that means NOS processed the request but couldnt get a solution id
                    // So we should negatively cache this as it is extremely likley not a transient error
                    // And we should return back an empty solution id
                    if (exception instanceof SolutionIdLookupException) {
                        return Try.success(StringUtils.EMPTY);
                    }
                    return Try.failure(exception);
                });
    }

    /**
     * Will do this later
     * @param logger            - Context Logger
     * @param eventClientRx     - RX Event Client
     * @param dataspace         - Dataspace
     * @param serviceId         - Service Id
     * @param processNetworkId  - Process Network Id
     * @param appName           - App Name
     * @param ownerId           - Owner Id
     * @return the solution id
     */
    public static Single<String> getSolutionIdFromRedis(ContextLogger logger,
                                                        EventClientRx eventClientRx,
                                                        String dataspace,
                                                        String serviceId,
                                                        String processNetworkId,
                                                        String appName,
                                                        String ownerId) {
        // Create redis client instance
        return getTLRedisClient(logger).flatMap(tlRedisClient -> {
            // TODO https://tracelink.jira.com/browse/TLNK-66070
            logger.info("Getting solution id from redis.  "
                    + "serviceId: " + serviceId
                    + "appName+Owner: " + appName + ownerId
                    + "processNetworkId: " + processNetworkId
                    + "dataspace: " + dataspace
            );
            // Create SolutionIdUtils instance
            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
            if (StringUtils.isNotEmpty(serviceId)) {
                // Look in redis for the solution id using the serviceId
                return solutionIdUtils.getSolutionIdFromServiceId(logger, serviceId, dataspace);
            } else if (StringUtils.isNotEmpty(appName) && StringUtils.isNotEmpty(ownerId)) {
                // Look in redis for the solution id using the appName + owner id
                return solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(logger, appName, ownerId, dataspace);
            } else if (StringUtils.isNotEmpty(processNetworkId)) {
                // Look in redis for the solution id using the processNetwork id
                return solutionIdUtils.getSolutionIdFromProcessNetworkId(logger, processNetworkId, dataspace);
            } else {
                return Single.error(
                        new SolutionIdLookupException("No appName, ownerId, serviceId or processNetworkId given"));
            }
        });

    }

    /**
     * Will do this later
     * @param logger            - Context Logger
     * @param eventClient       - Non-RX Event Client
     * @param dataspace         - Dataspace
     * @param serviceId         - Service Id
     * @param processNetworkId  - Process Network Id
     * @param appName           - App Name
     * @param ownerId           - Owner Id
     * @return the solution id
     */
    public static Try<String> getSolutionIdFromRedis(ContextLogger logger,
                                                     EventClient eventClient,
                                                     String dataspace,
                                                     String serviceId,
                                                     String processNetworkId,
                                                     String appName,
                                                     String ownerId) {
        // Create redis client instance
        return ScheduledRxUtils.tryFromSingle(getTLRedisClient(logger).flatMap(tlRedisClient -> {
            // TODO https://tracelink.jira.com/browse/TLNK-66070
            logger.info("Trying to get solution id from redis.  "
                    + "serviceId: " + serviceId
                    + "appName+Owner: " + appName + ownerId
                    + "processNetworkId: " + processNetworkId
                    + "dataspace: " + dataspace
            );
            // Create SolutionIdUtils instance
            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
            if (StringUtils.isNotEmpty(serviceId)) {
                // Look in redis for the solution id using the serviceId
                return solutionIdUtils.getSolutionIdFromServiceId(logger, serviceId, dataspace);
            } else if (StringUtils.isNotEmpty(appName) && StringUtils.isNotEmpty(ownerId)) {
                // Look in redis for the solution id using the appName + owner id
                return solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(logger, appName, ownerId, dataspace);
            } else if (StringUtils.isNotEmpty(processNetworkId)) {
                // Look in redis for the solution id using the processNetwork id
                return solutionIdUtils.getSolutionIdFromProcessNetworkId(logger, processNetworkId, dataspace);
            } else {
                return Single.error(
                        new SolutionIdLookupException("No appName, ownerId, serviceId or processNetworkId given"));
            }
        }));
    }


    // Util

    /**
     * Handles any Single.error() that the redisClients.getValueFromKey returned.
     * The most likely case we end up here is if we got back a KeyNotFoundException
     * In this case we would check to see if a redis table population was in progress
     * And utilize handleGetPopulationStatusResponse to handle that response.
     * If we are here and we didnt get a KeyNotFoundException, that means something
     * went wrong in getting the value from redis
     *
     * @param err       - throwable of the error we got back
     * @param logger    - context logger
     * @param dataspace - dataspace
     * @return If this was a KeyNotFoundException and the table was being populated, SolutionIdLookupException
     *              Otherwise, return Empty String this is so we can fallback onto NOS later on
     *
     */
    private static Single<String> handleRedisError(Throwable err,
                                                  ContextLogger logger,
                                                  String dataspace) {
        //TODO https://tracelink.jira.com/browse/TLNK-66070
        logger.info("Received Error From Redis");
        // If we got a key not found exception
        if (err instanceof KeyNotFoundException) {
            // Create SolutionIdUtils instance
            return getTLRedisClient(logger).flatMap(tlRedisClient -> {
                SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
                // check to see if a population was in progress
                return solutionIdUtils.getPopulationStatus(logger, dataspace)
                        // if there was an issue trying to get the population status return failed
                        // as this will treat the solution id as empty
                        .onErrorResumeNext(ex -> Single.just(FAILED.value()))
                        // then handle the response, see method for more comments
                        .flatMap(response -> handleGetPopulationStatusResponse(response, logger));


            });
        } else {
            // If it failed for any other reason,
            // log the error, for debugging purposes if this is frequently logged (it shouldnt)
            // then return an empty String
            logger.error(err.getMessage(), err);
            return Single.just(EMPTY);
        }
    }

    private static Single<String> handleGetPopulationStatusResponse(String response, ContextLogger logger) {
        // TODO https://tracelink.jira.com/browse/TLNK-66070
        logger.info("Handling PopulationStatusResponse");
        // If there was a population in progress, error with try again later error
        if (response.equalsIgnoreCase(IN_PROGRESS.value())) {
            logger.error("Solution Id Population in progress");
            return Single.error(new SolutionIdLookupException("Solution Id Population in progress. Try again later"));
        } else { // Otherwise return empty string, we couldnt find your solution id
            logger.info("No solution id population in progress. Return empty string");
            return Single.just(EMPTY);
        }
    }

    /**
     * Validates the String that we got back from Redis. This is successful redis response.
     * But solution id value may be corrupted or empty. In the case that it is empty, this
     * function WILL call NOS getSolutionId (Via Rx Call) IF the feature flag is set to true.
     * @param logger        - ContextLogger
     * @param eventClientRx - RX Event Client
     * @param appName       - App Name
     * @param ownerId       - Owner ID
     * @param serviceId     - Service ID
     * @param solutionId    - Solution ID
     * @return Maybe of type String, can be equal to solutionId, empty, or a SolutionIdLookupException
     */
    private static Maybe<String> validateSolutionId(ContextLogger logger,
                                                   EventClientRx eventClientRx,
                                                   String appName,
                                                   String ownerId,
                                                   String serviceId,
                                                   String solutionId) {

        //TODO https://tracelink.jira.com/browse/TLNK-66070
        logger.info("Validating the solution response");

        // if the solution id is empty
        if (StringUtils.isEmpty(solutionId)) {
            logger.info("Solution id empty");
            // Check to see if we should fall back to using NOS get-solution-id
            // I am defaulting to true, because it is safer to assume
            // if this flag isnt set that we should use the fall back method.
            // Rather than counting on this likely forgotten config map value will be set to true.
            boolean getSolutionIdFallBack = featureFlagClient.check(NOS_GET_SOLUTION_ID_FALLBACK, true, headers);
            // if yes, we should fall back
            if (getSolutionIdFallBack) {
                logger.info("Falling back to NOS for solution id");
                return SolutionIdCache.getSolutionIdNOS(appName, ownerId, serviceId, eventClientRx, logger)
                        // if there was an error, return this to the user. This error is with getting
                        // the solution id from NOS NOT that there was no solution id
                        .onErrorResumeNext(ex -> Single.error(new SolutionIdLookupException(
                                "Failed to get solution id from NOS. Reason: " + ex.getMessage() , ex)))
                        .toMaybe();
            }
        } else { // We got something back from Redis
            logger.info("Received response from redis: " + solutionId);
            List<String> corruptionSolutionIds = List.of(BASE_SOLUTION_CORRUPTED, CUSTOMER_SOLUTION_CORRUPTED);
            if (corruptionSolutionIds.contains(solutionId)) {
                return Maybe.error(new SolutionIdLookupException(
                        appName + " with owner id " + ownerId + " solution id corrupted: " + solutionId));
            } else if (! solutionId.equals(NO_SOLUTION_FOUND)) { // If the solution id is not NO_SOLUTION_FOUND
                // This means that we found a valid solution id, use it to create the Solution Client Impl
                return Maybe.just(solutionId);
            }
        }
        // Otherwise return a solution client impl with an empty solution id
        // This is because if we havent returned yet that means that either
        // the solution id is either empty or is NO_SOLUTION_FOUND
        return Maybe.just(EMPTY);
    }

    /**
     * Validates the String that we got back from Redis. This is successful redis response.
     * But solution id value may be corrupted or empty. In the case that it is empty, this
     * function WILL call NOS getSolutionId (Via Non-Rx Call) IF the feature flag is set to true.
     * @param logger        - ContextLogger
     * @param eventClient   - Non Event Client
     * @param appName       - App Name
     * @param ownerId       - Owner ID
     * @param serviceId     - Service ID
     * @param solutionId    - Solution ID
     * @return Maybe of String -- fill in
     */
    private static Maybe<String> validateSolutionId(ContextLogger logger,
                                                   EventClient eventClient,
                                                   String appName,
                                                   String ownerId,
                                                   String serviceId,
                                                   String solutionId) {
        //TODO https://tracelink.jira.com/browse/TLNK-66070
        logger.info("Validating the solution response");
        // if the solution id is empty
        if (StringUtils.isEmpty(solutionId)) {
            logger.info("Solution id empty");
            // Because this is coming from a non-Rx request, we cant check the feature toggle client
            // This means that we have to rely on the system properties. If that is also null, then return true
            Boolean getSolutionIdFallback =
                    Optional.of(Boolean.parseBoolean(System.getProperty(NOS_GET_SOLUTION_ID_FALLBACK)))
                            .orElse(true);
            if (getSolutionIdFallback) {
                // Make sure that either we have both the appName and OwnerId
                // OR that we have a serviceId
                logger.info("Falling back to NOS for solution id");
                if ((isNotEmpty(appName) && isNotEmpty(ownerId))
                        || (isNotEmpty(serviceId))) {
                    return SolutionIdCache.getSolutionIdNOS(appName, ownerId, serviceId, eventClient, logger)
                            // if there was an error, return this to the user. This error is with getting
                            // the solution id from NOS NOT that there was no solution id
                            .recoverWith(ex -> Try.failure(new SolutionIdLookupException(
                                    "Failed to get solution id from NOS. Reason: " + ex.getMessage() , ex)))
                            .toMaybe();
                } else {
                    // If we dont have appName+Owner or serviceId don't even bother calling NOS, just fail
                    // This case really should never happen
                    return Maybe.error(new SolutionIdLookupException("Unable to lookup solution id because of missing "
                            + "appName, ownerID, and serviceId"));
                }

            }
        } else { // We got something back from Redis
            logger.info("Received response from redis: " + solutionId);
            List<String> corruptionSolutionIds = List.of(BASE_SOLUTION_CORRUPTED, CUSTOMER_SOLUTION_CORRUPTED);
            // Check to see if the solutionId is corrupted
            if (corruptionSolutionIds.contains(solutionId)) {
                // if it is return a solution id lookup exception with the corruption value
                return Maybe.error(new SolutionIdLookupException(
                        appName + " with owner id " + ownerId + " solution id corrupted: " + solutionId));
            } else if (! solutionId.equals(NO_SOLUTION_FOUND)) { // If the solution id is not NO_SOLUTION_FOUND
                // This means that we found a valid solution id, use it to create the Solution Client Impl
                return Maybe.just(solutionId);
            }
            // if we are here that means that the solution id was NO_SOLUTION_FOUND.
            // Therefore, just return an empty string below
        }
        // Otherwise return a solution client impl with an empty solution id
        // This is because if we havent returned yet that means that either
        // the solution id is either empty or is NO_SOLUTION_FOUND
        return Maybe.just(EMPTY);
    }

    private static Single<TLRedisClient> getTLRedisClient(ContextLogger logger) {
        return TLRedisClientRegistry.getProvider().getClient(new TLRedisClientConfig().withLogger(logger))
                .doOnError(error -> logger.error("Unable to get Redis client: ", error));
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

    private static String generateCacheKey(String appName,
                                           String ownerId,
                                           String processNetworkId,
                                           String serviceId) throws BadRequestException {
        if (StringUtils.isNotEmpty(serviceId)) {
            return serviceId;
        } else if (StringUtils.isNotEmpty(appName) && StringUtils.isNotEmpty(ownerId)) {
            return generateCacheKey(appName, ownerId);
        } else if (StringUtils.isNotEmpty(processNetworkId)) {
            return processNetworkId;
        } else {
            throw new BadRequestException(
                    "Failed to get solution id. No appName, ownerId, processNetworkId or service Id provided");
        }
    }

    private static String generateCacheKey(String appName,
                                           String ownerId) {
        return String.join(DELIMITER, appName, ownerId);
    }
}