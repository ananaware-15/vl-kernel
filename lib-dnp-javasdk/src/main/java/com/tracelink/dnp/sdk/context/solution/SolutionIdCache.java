package com.tracelink.dnp.sdk.context.solution;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheStats;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;

import io.reactivex.SingleSource;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.common.protocol.types.Field;

import javax.validation.constraints.Null;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.BASE_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.CUSTOMER_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.NO_SOLUTION_FOUND;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.FAILED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.IN_PROGRESS;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.USE_REDIS_FOR_SOLUTION_ID_LOOKUP;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;


public class SolutionIdCache {

    private static final SolutionIdCache INSTANCE = new SolutionIdCache();
    private static final String DELIMITER = ".";
    private static final long MAX_SIZE = 2000;
    private static final long TIME_TO_LIVE = 5;

    private static volatile DnpContextRx startupContextRx;
    private static volatile DnpContext startupContext;
    private static final Object LOCK = new Object();


    private final Cache<String, String> solutionIdCache;

    private SolutionIdCache() {
        solutionIdCache = CacheBuilder.newBuilder()
                .maximumSize(MAX_SIZE)
                .expireAfterWrite(TIME_TO_LIVE, TimeUnit.MINUTES)
                .recordStats()
                .build();
    }

    /**
     * Singleton pattern to get a startup context
     * This context will be the same as the one used when creating the FeatureFlagClient
     * And it should only be called by the DnpContextRxImpl after first initializing the FeatureFlagClient
     *
     * @param context   DnpContextRx
     */
    public static void setStartupContextRx(DnpContextRx context) {
        if (startupContextRx == null) {
            synchronized (LOCK) {
                if (startupContextRx == null) {
                    context.log().info("Initializing the FeatureToggleClient");
                    FeatureToggleClient.initialize(context);
                    startupContextRx = context;
                }
            }
        }
    }

    public static DnpContextRx getStartupContextRx() {
        return startupContextRx;
    }

    public static DnpContext getStartupContext() {
        return startupContext;
    }

    /**
     * Singleton pattern to get a startup context
     * This context will be the same as the one used when creating the FeatureFlagClient
     * And it should only be called by the DnpContextImpl after first initializing the FeatureFlagClient
     *
     * @param context   DnpContext
     */
    public static void setStartupContext(DnpContext context) {
        if (startupContext == null) {
            synchronized (LOCK) {
                if (startupContext == null) {
                    startupContext = context;
                }
            }
        }
    }

    /**
     * Get the solution id by appName and owner or by processNetwork id
     *
     * @param appName                           - App Name
     * @param ownerId                           - Owner ID
     * @param processNetworkId                  - Process Network ID
     * @param dataspace                         - Dataspace
     * @param eventClient                       - Non-RX Event Client
     * @param logger                            - Context logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     * @return The solution id
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            String dataspace,
                                            EventClient eventClient,
                                            ContextLogger logger,
                                            Boolean ignoreSolutionIdLookupException) {
        return getSolutionId(appName, ownerId, processNetworkId, EMPTY, dataspace, eventClient,
                logger, ignoreSolutionIdLookupException);
    }

    /**
     * Get the solution id by appName and owner or by processNetwork id
     *
     * @param appName                           - App Name
     * @param ownerId                           - Owner ID
     * @param processNetworkId                  - Process Network ID
     * @param dataspace                         - Dataspace
     * @param eventClientRx                     - RX Event Client
     * @param logger                            - Context logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     * @return The solution id
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               String dataspace,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger,
                                               Boolean ignoreSolutionIdLookupException) {
        return getSolutionId(appName, ownerId, processNetworkId, EMPTY, dataspace, eventClientRx,
                logger, ignoreSolutionIdLookupException);
    }

    /**
     * Get the solution id by service id
     * @param serviceId                         - Service Id
     * @param dataspace                         - Dataspace
     * @param eventClientRx                     - RX Event Client
     * @param logger                            - Context Logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     * @return The solution id
     */
    public static Single<String> getSolutionId(String serviceId,
                                               String dataspace,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger,
                                               Boolean ignoreSolutionIdLookupException) {
        return getSolutionId(EMPTY, EMPTY, EMPTY, serviceId, dataspace, eventClientRx,
                logger, ignoreSolutionIdLookupException);
    }

    /**
     * Get the solution id by service id
     * @param serviceId                         - Service Id
     * @param dataspace                         - Dataspace
     * @param eventClient                       - Non-RX Event Client
     * @param logger                            - Context Logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     * @return The solution id
     */
    public static Try<String> getSolutionId(String serviceId,
                                            String dataspace,
                                            EventClient eventClient,
                                            ContextLogger logger,
                                            Boolean ignoreSolutionIdLookupException) {
        return getSolutionId(EMPTY, EMPTY, EMPTY, serviceId, dataspace, eventClient,
                logger, ignoreSolutionIdLookupException);
    }

    /**
     * Retrieve the Solution ID from the local cache, if it is not present in the cache.
     * then try from Redis,  if it is not present in redis
     * AND if feature flag is true, then fall back on NAA (via non-RX call)
     *
     * @param appName                           - App Name
     * @param ownerId                           - Owner ID
     * @param processNetworkId                  - Process Network ID
     * @param serviceId                         - Service Id
     * @param dataspace                         - Dataspace
     * @param eventClient                       - Non-RX Event Client
     * @param logger                            - Context logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     * @return The solution id
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            String serviceId,
                                            String dataspace,
                                            EventClient eventClient,
                                            ContextLogger logger,
                                            Boolean ignoreSolutionIdLookupException) {
        if (PropertiesUtils.isLocal()) {
            return Try.success(PropertiesUtils.getLocalSolutionId());
        } else {
            try {
                return Try.ofNullable(checkCacheForEntry(serviceId, appName, ownerId, processNetworkId))
                        .recoverWith(ex -> ScheduledRxUtils.tryFromSingle(
                                getSolutionIdInternal(logger, eventClient, dataspace, serviceId,
                                        processNetworkId, appName, ownerId, ignoreSolutionIdLookupException).toSingle()
                        ));
            } catch (BadRequestException e) {
                return Try.failure(new SolutionIdLookupException(e.getMessage(), e));
            }
        }
    }

    /**
     * Retrieve the Solution ID from the local cache, if it is not present in the cache.
     * then try from Redis,  if it is not present in redis
     * AND if feature flag is true, then fall back on NAA (via RX call)
     *
     * @param appName                           - App Name
     * @param ownerId                           - Owner ID
     * @param processNetworkId                  - Process Network ID
     * @param serviceId                         - Service ID
     * @param dataspace                         - Dataspace
     * @param eventClientRx                     - RX Event Client
     * @param logger                            - Context logger
     * @param ignoreSolutionIdLookupException   - IgnoreSolutionIdLookupException
     * @return The solution id
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               String serviceId,
                                               String dataspace,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger,
                                               Boolean ignoreSolutionIdLookupException) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(PropertiesUtils.getLocalSolutionId());
        } else {
            return Maybe.fromCallable(() -> checkCacheForEntry(serviceId, appName, ownerId, processNetworkId))
                    .switchIfEmpty(Single.defer(() -> getSolutionIdInternal(logger, eventClientRx, dataspace, serviceId,
                            processNetworkId, appName, ownerId, ignoreSolutionIdLookupException)
                            .toSingle()));
        }
    }

    private static Maybe<String> getSolutionIdInternal(ContextLogger logger,
                                                       EventClientRx eventClientRx,
                                                       String dataspace,
                                                       String serviceId,
                                                       String processNetworkId,
                                                       String appName,
                                                       String ownerId,
                                                       Boolean ignoreSolutionIdLookupException) {
        boolean temp = false;

        try {
            temp = FeatureToggleClient.check(USE_REDIS_FOR_SOLUTION_ID_LOOKUP,
                    false, getStartupContextRx());
        } catch (NullPointerException nullPointerException) {
            logger.warn("Failed to check value of TL_2564_REDIS_SOLUTION_ID. Using default value");
        }

        final boolean useRedisForSolutionIdLookup = temp;
        // if true, then get the solution id from redis
        if (useRedisForSolutionIdLookup) {
            logger.info("Using redis for solution id lookup");
            logger.trace("ignore SolutionId lookup exception ? {}", ignoreSolutionIdLookupException);
            if (ignoreSolutionIdLookupException) {
                return getSolutionIdFromRedis(logger, dataspace, serviceId, processNetworkId, appName, ownerId)
                        .onErrorResumeNext(ex -> handleRedisError(ex, logger, ignoreSolutionIdLookupException))
                        .toMaybe()
                        .flatMap(solutionId ->
                                validateSolutionId(logger, eventClientRx, appName, ownerId,
                                        serviceId, solutionId, useRedisForSolutionIdLookup,
                                        ignoreSolutionIdLookupException));
            } else {
                // Create SolutionIdUtils instance
                return getTLRedisClient(logger).flatMapMaybe(tlRedisClient -> {
                    SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
                    // check to see if a population was in progress
                    return solutionIdUtils.getPopulationStatus(logger, dataspace)
                            // if there was an issue trying to get the population status return failed
                            // as this will treat the solution id as empty
                            .onErrorResumeNext(ex -> Single.just(FAILED.value()))
                            // then handle the response, see method for more comments
                            .flatMap(response -> handleGetPopulationStatusResponse(response, logger))
                            // if there were no errors (meaning a population wasnt in progress)
                            // try and get the solution id from redis
                            .flatMap(ign -> NetworkAdminClient.resolveProcessNetwork(logger, eventClientRx,
                                    appName, ownerId, processNetworkId))
                            .onErrorResumeNext(err -> Single.error(
                                    new SolutionIdLookupException("Failed to resolve processNetwork", err)))
                            .flatMapMaybe(resolvedProcessNetworkId ->
                                    getSolutionIdFromRedis(logger, dataspace, serviceId,
                                            resolvedProcessNetworkId, appName, ownerId)
                                            .onErrorResumeNext(ex -> handleRedisError(ex, logger,
                                                    ignoreSolutionIdLookupException))
                                            .toMaybe()
                                            .flatMap(solutionId ->
                                                    validateSolutionId(logger, eventClientRx, appName, ownerId,
                                                            serviceId, solutionId, useRedisForSolutionIdLookup,
                                                            ignoreSolutionIdLookupException)));
                });
            }
        }

        // Otherwise, send validateSolutionId with an empty String for the solution id
        // An empty solution id means that validateSolutionId will use network-administration to get the solution id
        return validateSolutionId(logger, eventClientRx, appName, ownerId,
                serviceId, EMPTY, useRedisForSolutionIdLookup, ignoreSolutionIdLookupException)
                .map(solutionId -> updateCache(solutionId, serviceId, appName, ownerId, processNetworkId));
    }


    private static Maybe<String> getSolutionIdInternal(ContextLogger logger,
                                                       EventClient eventClient,
                                                       String dataspace,
                                                       String serviceId,
                                                       String processNetworkId,
                                                       String appName,
                                                       String ownerId,
                                                       Boolean ignoreSolutionIdLookupException) {

        ConfigurationClient configurationClient = getStartupContext().configuration();
        Map configMap = ((ConfigurationClientImpl) configurationClient).getConfigMap();

        // If the config map is non null, then use the value in the config map if it is there
        boolean useRedisForSolutionIdLookup = (Objects.nonNull(configMap))
                && MapUtils.getBoolean(configMap, USE_REDIS_FOR_SOLUTION_ID_LOOKUP, false);
        if (useRedisForSolutionIdLookup) {
            logger.trace("ignore SolutionId lookup exception ? {}", ignoreSolutionIdLookupException);
            if (ignoreSolutionIdLookupException) {
                return getSolutionIdFromRedis(logger, dataspace, serviceId, processNetworkId, appName, ownerId)
                        .onErrorResumeNext(ex -> handleRedisError(ex, logger, ignoreSolutionIdLookupException))
                        .toMaybe()
                        .flatMap(solutionId ->
                                validateSolutionId(logger, eventClient, appName, ownerId,
                                        serviceId, solutionId, useRedisForSolutionIdLookup,
                                        ignoreSolutionIdLookupException));
            } else {
                // Create SolutionIdUtils instance
                return getTLRedisClient(logger).flatMapMaybe(tlRedisClient -> {
                    SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
                    // check to see if a population was in progress
                    return solutionIdUtils.getPopulationStatus(logger, dataspace)
                            // if there was an issue trying to get the population status return failed
                            // as this will treat the solution id as empty
                            .onErrorResumeNext(ex -> Single.just(FAILED.value()))
                            // then handle the response, see method for more comments
                            .flatMap(response -> handleGetPopulationStatusResponse(response, logger))
                            .flatMap(ign -> NetworkAdminClient.resolveProcessNetwork(logger, eventClient,
                                    appName, ownerId, processNetworkId).toSingle()
                                    .onErrorResumeNext(err -> Single.error(
                                            new SolutionIdLookupException("Failed to resolve processNetwork", err))))
                            // if there were no errors (meaning a population wasnt in progress)
                            // try and get the solution id from redis)
                            .flatMapMaybe(resolvedProcessNetworkId ->
                                    getSolutionIdFromRedis(logger, dataspace, serviceId,
                                            resolvedProcessNetworkId, appName, ownerId)
                                            .onErrorResumeNext(ex ->
                                                    handleRedisError(ex, logger, ignoreSolutionIdLookupException))
                                            .toMaybe()
                                            .flatMap(solutionId ->
                                                    validateSolutionId(logger, eventClient, appName, ownerId,
                                                            serviceId, solutionId, useRedisForSolutionIdLookup,
                                                            ignoreSolutionIdLookupException)));
                });
            }
        }
        // Otherwise, send validateSolutionId with an empty String for the solution id
        // An empty solution id means that validateSolutionId will use network-adminstration to get the solution id
        return validateSolutionId(logger, eventClient, appName, ownerId,
                serviceId, EMPTY, useRedisForSolutionIdLookup, ignoreSolutionIdLookupException)
                .map(solutionId -> updateCache(solutionId, serviceId, appName, ownerId, processNetworkId));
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
                    // When NOS sends back a SolutionIdLookupException (23.1+) or BadRequestException (pre 23.1)
                    // When this is returned that means they were unable to get a solution id
                    // Return an empty string. This could be a valid use case
                    if (exception instanceof SolutionIdLookupException
                            || exception instanceof BadRequestException) {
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
                    // When NOS sends back a SolutionIdLookupException (23.1+) or BadRequestException (pre 23.1)
                    // When this is returned that means they were unable to get a solution id
                    // Return an empty string. This could be a valid use case
                    if (exception instanceof SolutionIdLookupException
                            || exception instanceof BadRequestException) {
                        return Try.success(EMPTY);
                    }
                    return Try.failure(exception);
                });
    }

    /**
     * Will do this later
     * @param logger            - Context Logger
     * @param dataspace         - Dataspace
     * @param serviceId         - Service Id
     * @param processNetworkId  - Process Network Id
     * @param appName           - App Name
     * @param ownerId           - Owner Id
     * @return the solution id
     */
    public static Single<String> getSolutionIdFromRedis(ContextLogger logger,
                                                        String dataspace,
                                                        String serviceId,
                                                        String processNetworkId,
                                                        String appName,
                                                        String ownerId) {
        // Create redis client instance
        return getTLRedisClient(logger).flatMap(tlRedisClient -> {
            logger.debug("Getting solution id from redis with serviceId: " + serviceId
                    + ", appName+Owner: " + appName + ownerId
                    + ", processNetworkId: " + processNetworkId
                    + ", dataspace: " + dataspace);
            // Create SolutionIdUtils instance
            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
            if (StringUtils.isNotEmpty(processNetworkId)) {
                // Look in redis for the solution id using the processNetwork id
                return solutionIdUtils.getSolutionIdFromProcessNetworkId(logger, processNetworkId, dataspace);
            } else if (StringUtils.isNotEmpty(serviceId)) {
                // Look in redis for the solution id using the serviceId
                return solutionIdUtils.getSolutionIdFromServiceId(logger, serviceId, dataspace);
            } else if (StringUtils.isNotEmpty(appName) && StringUtils.isNotEmpty(ownerId)) {
                // Look in redis for the solution id using the appName + owner id
                return solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(logger, appName, ownerId, dataspace);
            } else {
                return Single.error(
                        new SolutionIdLookupException("No appName, ownerId, serviceId or processNetworkId given"));
            }
        });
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
     * @param err                               - throwable of the error we got back
     * @param logger                            - context logger
     * @param ignoreSolutionIdLookupException   - ignoreSolutionIdLookupException
     * @return Rewrite this
     *
     */
    private static Single<String> handleRedisError(Throwable err,
                                                   ContextLogger logger,
                                                   Boolean ignoreSolutionIdLookupException) {
        logger.debug("Received Error From Redis");
        // If we got a key not found exception
        if (err instanceof KeyNotFoundException) {
            return Single.just(EMPTY);
        } else {
            // If it failed for any other reason,
            // log the error, for debugging purposes if this is frequently logged (it shouldnt)
            logger.error(err.getMessage(), err);

            // if ignoreSolutionIdLookupException is true, return an empty String, otherwise return the error
            return (ignoreSolutionIdLookupException) ? Single.just(EMPTY) : Single.error(err);
        }
    }

    private static Single<String> handleGetPopulationStatusResponse(String response, ContextLogger logger) {
        // If there was a population in progress, error with try again later error
        if (response.equalsIgnoreCase(IN_PROGRESS.value())) {
            logger.error("Solution Id Population in progress. Please try again later");
            return Single.error(new SolutionIdLookupException("Solution Id Population in progress"));
        } else { // Otherwise return empty string, we couldnt find your solution id
            logger.debug("No solution id population in progress. Return empty string");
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
                                                    String solutionId,
                                                    Boolean useRedisForSolutionIdLookup,
                                                    Boolean ignoreSolutionIdLookupException) {
        if (StringUtils.isEmpty(solutionId)) {
            // ONLY use NOS to get the solution id if we didnt go to redis before,
            // AND this isnt a base app (ignoreSolutionIdLookupException is true)
            if (!(useRedisForSolutionIdLookup || ignoreSolutionIdLookupException)) {
                logger.debug("Using NOS to get solution id");
                return SolutionIdCache.getSolutionIdNOS(appName, ownerId, serviceId, eventClientRx, logger)
                        // if there was an error, return this to the user. This error is with getting
                        // the solution id from NOS NOT that there was no solution id
                        .onErrorResumeNext(ex -> Single.error(new SolutionIdLookupException(
                                "Failed to get solution id from NOS. Reason: " + ex.getMessage() , ex)))
                        .toMaybe();
            } else {
                // If we did go to redis, or this is a base app return an empty solution id
                return Maybe.just(EMPTY);
            }
        } else { // We got something back from Redis
            logger.info("Solution id from redis: " + solutionId);
            List<String> corruptionSolutionIds = List.of(BASE_SOLUTION_CORRUPTED, CUSTOMER_SOLUTION_CORRUPTED);
            // If the solution id is corrupted
            if (corruptionSolutionIds.contains(solutionId)) {
                // This check is here to make sure NOS or other vital apps
                // dont stop creating their startup calls if say the solution id isnt ready in redis
                if (ignoreSolutionIdLookupException) {
                    logger.error(appName + " has corrupted base solution. Contact NOS team immediately.");
                    return Maybe.just(EMPTY);
                }
                // The apps solution is corrupted. This error is fatal for an app.
                return Maybe.error(new SolutionIdLookupException(
                        appName + " with owner id " + ownerId + " solution id corrupted: " + solutionId));
            } else if (solutionId.equals(NO_SOLUTION_FOUND)) { // If the solution id is NO_SOLUTION_FOUND
                // return an empty string this was put into redis on purpose from NOS and is a valid use case
                return Maybe.just(EMPTY);
            } else {
                // This means that we found a valid solution id, use it to create the Solution Client Impl
                return Maybe.just(solutionId);
            }
        }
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
     * @return Maybe of type String, can be equal to solutionId, empty, or a SolutionIdLookupException
     */
    private static Maybe<String> validateSolutionId(ContextLogger logger,
                                                    EventClient eventClient,
                                                    String appName,
                                                    String ownerId,
                                                    String serviceId,
                                                    String solutionId,
                                                    Boolean useRedisForSolutionIdLookup,
                                                    Boolean ignoreSolutionIdLookupException) {
        if (StringUtils.isEmpty(solutionId)) {
            // ONLY use NOS to get the solution id if we didnt go to redis before,
            // AND this isnt a base app (ignoreSolutionIdLookupException is true)
            if (!(useRedisForSolutionIdLookup || ignoreSolutionIdLookupException)) {
                return SolutionIdCache.getSolutionIdNOS(appName, ownerId, serviceId, eventClient, logger)
                        // if there was an error, return this to the user. This error is with getting
                        // the solution id from NOS NOT that there was no solution id
                        .mapException(ex -> new SolutionIdLookupException(
                                "Failed to get solution id from NOS. Reason: " + ex.getMessage() , ex))
                        .toMaybe();
            } else {
                // If we did go to redis, or this is a base app return an empty solution id
                return Maybe.just(EMPTY);
            }
        } else { // We got something back from Redis
            List<String> corruptionSolutionIds = List.of(BASE_SOLUTION_CORRUPTED, CUSTOMER_SOLUTION_CORRUPTED);
            // If the solution id is corrupted
            if (corruptionSolutionIds.contains(solutionId)) {
                // This check is here to make sure NOS or other vital apps
                // dont stop creating their startup calls if say the solution id isnt ready in redis
                if (ignoreSolutionIdLookupException) {
                    logger.error(appName + " has corrupted base solution. Contact NOS team immediately.");
                    // Should add a metric here to do something loud
                    return Maybe.just(EMPTY);
                }
                // The customers solution is corrupted. This error is fatal for an app.
                return Maybe.error(new SolutionIdLookupException(
                        appName + " with owner id " + ownerId + " solution id corrupted: " + solutionId));
            } else if (solutionId.equals(NO_SOLUTION_FOUND)) { // If the solution id is NO_SOLUTION_FOUND
                // return an empty string this was put into redis on purpose from NOS and is a valid use case
                return Maybe.just(EMPTY);
            } else {
                // This means that we found a valid solution id, use it to create the Solution Client Impl
                return Maybe.just(solutionId);
            }
        }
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

    private static String getCacheKey(String appName,
                                           String ownerId,
                                           String processNetworkId,
                                           String serviceId) throws BadRequestException {
        if (StringUtils.isNotEmpty(processNetworkId)
                && StringUtils.isNotEmpty(appName)
                && StringUtils.isNotEmpty(ownerId)) {
            return generateCacheKey(appName, ownerId, processNetworkId);
        } else if (StringUtils.isNotEmpty(serviceId)) {
            return serviceId;
        } else if (StringUtils.isNotEmpty(appName) && StringUtils.isNotEmpty(ownerId)) {
            return generateCacheKey(appName, ownerId);
        } else {
            throw new BadRequestException(
                    "Failed to get solution id. No appName, ownerId, processNetworkId or service Id provided");
        }
    }

    private static String checkCacheForEntry(String serviceId, String appName,
                                             String ownerId, String processNetworkId) throws BadRequestException {

        // If we have a processNetworkId
        if (StringUtils.isNotEmpty(processNetworkId)) {
            // Check a cache entry for the key processNetworkId_appName_OwnerId
            String potentialSolutionId = INSTANCE.solutionIdCache.getIfPresent(
                    getCacheKey(appName, ownerId, processNetworkId, serviceId));
            if (Objects.nonNull(potentialSolutionId)) {
                // If this is a cache hit use this solution id
                return potentialSolutionId;
            } else {
                // If not set the processNetworkId to be empty
                // so that the below doesnt take processNetworkId into account
                processNetworkId = EMPTY;
            }
        }
        // Otherwise check the cache entry for either a service id or appName and Owner key
        return INSTANCE.solutionIdCache.getIfPresent(getCacheKey(appName, ownerId, processNetworkId, serviceId));
    }

    private static String updateCache(String solutionId, String serviceId,
                                      String appName, String ownerId, String processNetworkId) {
        try {
            String key = getCacheKey(appName, ownerId, processNetworkId, serviceId);
            INSTANCE.solutionIdCache.put(key, solutionId);
        } catch (BadRequestException e) {
            // This should never happen as we went to redis and got a value from some combination of these
        }
        return solutionId;
    }


    private static String generateCacheKey(String appName,
                                           String ownerId,
                                           String processNetwork) {
        return String.join(DELIMITER, appName, ownerId, processNetwork);
    }

    private static String generateCacheKey(String appName,
                                           String ownerId) {
        return String.join(DELIMITER, appName, ownerId);
    }
}