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
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.networkadminclient.NetworkAdminClient;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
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
    private static final String GET_SOLUTION_ID_METRIC = "getSolutionId";
    private static volatile DnpContextRx startupContextRx;
    private static volatile DnpContext startupContext;
    private static volatile DnpContextBuilder dnpContextBuilder;
    private static volatile DefaultMetricRegistry metricRegistry;

    private final Cache<String, String> solutionIdCache;

    private SolutionIdCache() {
        solutionIdCache = CacheBuilder.newBuilder()
                .maximumSize(MAX_SIZE)
                .expireAfterWrite(TIME_TO_LIVE, TimeUnit.MINUTES)
                .recordStats()
                .build();
    }

    /**
     * Set the dnpContextRx
     *
     * @param context   DnpContextRx
     */
    public static void setStartupContextRx(DnpContextRx context) {
        startupContextRx = context;
    }

    public static void setBuilder(DnpContextBuilder builder) {
        dnpContextBuilder = builder;
        metricRegistry = DefaultMetricRegistry.instance(dnpContextBuilder.getModuleContext());
    }

    public static DnpContextRx getStartupContextRx() {
        return startupContextRx;
    }

    public static DnpContext getStartupContext() {
        return startupContext;
    }

    /**
     * Set the startupContext
     * @param context   DnpContext
     */
    public static void setStartupContext(DnpContext context) {
        startupContext = context;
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
     * @param s3SolutionIdFallback   - s3SolutionIdFallback
     * @return The solution id
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            String dataspace,
                                            EventClient eventClient,
                                            ContextLogger logger,
                                            Boolean s3SolutionIdFallback) {
        return getSolutionId(appName, ownerId, processNetworkId, EMPTY, dataspace, eventClient,
                logger, s3SolutionIdFallback);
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
     * @param s3SolutionIdFallback   - s3SolutionIdFallback
     * @return The solution id
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               String dataspace,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger,
                                               Boolean s3SolutionIdFallback) {
        return getSolutionId(appName, ownerId, processNetworkId, EMPTY, dataspace, eventClientRx,
                logger, s3SolutionIdFallback);
    }

    /**
     * Get the solution id by service id
     * @param serviceId                         - Service Id
     * @param dataspace                         - Dataspace
     * @param eventClientRx                     - RX Event Client
     * @param logger                            - Context Logger
     * @param s3SolutionIdFallback   - s3SolutionIdFallback
     * @return The solution id
     */
    public static Single<String> getSolutionId(String serviceId,
                                               String dataspace,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger,
                                               Boolean s3SolutionIdFallback) {
        return getSolutionId(EMPTY, EMPTY, EMPTY, serviceId, dataspace, eventClientRx,
                logger, s3SolutionIdFallback);
    }

    /**
     * Get the solution id by service id
     * @param serviceId                         - Service Id
     * @param dataspace                         - Dataspace
     * @param eventClient                       - Non-RX Event Client
     * @param logger                            - Context Logger
     * @param s3SolutionIdFallback   - s3SolutionIdFallback
     * @return The solution id
     */
    public static Try<String> getSolutionId(String serviceId,
                                            String dataspace,
                                            EventClient eventClient,
                                            ContextLogger logger,
                                            Boolean s3SolutionIdFallback) {
        return getSolutionId(EMPTY, EMPTY, EMPTY, serviceId, dataspace, eventClient,
                logger, s3SolutionIdFallback);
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
     * @param s3SolutionIdFallback   - s3SolutionIdFallback
     * @return The solution id
     */
    public static Try<String> getSolutionId(String appName,
                                            String ownerId,
                                            String processNetworkId,
                                            String serviceId,
                                            String dataspace,
                                            EventClient eventClient,
                                            ContextLogger logger,
                                            Boolean s3SolutionIdFallback) {
        if (PropertiesUtils.isLocal()) {
            return Try.success(PropertiesUtils.getLocalSolutionId());
        } else {
            return Try.ofNullable(() -> checkCacheForEntry(serviceId, appName, ownerId, processNetworkId))
                    .recoverWith(ex -> ScheduledRxUtils.tryFromSingle(
                            getSolutionIdInternal(logger, eventClient, dataspace, serviceId,
                                    processNetworkId, appName, ownerId, s3SolutionIdFallback)
                    ));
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
     * @param s3SolutionIdFallback   - s3SolutionIdFallback
     * @return The solution id
     */
    public static Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               String serviceId,
                                               String dataspace,
                                               EventClientRx eventClientRx,
                                               ContextLogger logger,
                                               Boolean s3SolutionIdFallback) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(PropertiesUtils.getLocalSolutionId());
        } else {
            return Maybe.fromCallable(() -> checkCacheForEntry(serviceId, appName, ownerId, processNetworkId))
                    .switchIfEmpty(Single.defer(() -> getSolutionIdInternal(logger, eventClientRx, dataspace, serviceId,
                            processNetworkId, appName, ownerId, s3SolutionIdFallback)));
        }
    }

    private static Single<String> getSolutionIdInternal(ContextLogger logger,
                                                       EventClientRx eventClientRx,
                                                       String dataspace,
                                                       String serviceId,
                                                       String processNetworkId,
                                                       String appName,
                                                       String ownerId,
                                                       Boolean s3SolutionIdFallback) {

        Single<Boolean> useRedisForSolutionIdLookup =
                FeatureToggleClient.checkRx(USE_REDIS_FOR_SOLUTION_ID_LOOKUP, true, getStartupContextRx());

        var sample = Timer.start();
        var featureCheckSample = Timer.start();
        return useRedisForSolutionIdLookup
                .doOnEvent((ign, ex) -> recordGetSolutionIdTimer(featureCheckSample, "featureCheck"))
                .flatMap(useRedis -> {
                    logger.addBusinessContext("s3SolutionIdFallback", String.valueOf(s3SolutionIdFallback));
                    logger.addBusinessContext("useRedisForSolutionIdLookup", String.valueOf(useRedis));

                    if (useRedis) {
                        // Create SolutionIdUtils instance
                        return getTLRedisClient(logger).flatMap(tlRedisClient -> {

                            String resolvedProcessNetwork
                                    = validateProcessNetwork(processNetworkId, appName, ownerId, s3SolutionIdFallback);

                            // If there is a processNetwork first resolve it
                            // This call will eventually be replaced by going to redis to get this information
                            return getSolutionIdFromRedis(logger, dataspace, serviceId, resolvedProcessNetwork,
                                    appName, ownerId, tlRedisClient)
                                    .onErrorResumeNext(ex ->
                                            handleRedisError(ex, dataspace, s3SolutionIdFallback, logger,
                                                    startupContextRx, appName, tlRedisClient))
                                    .flatMap(solutionId -> validateSolutionId(logger, eventClientRx, appName, ownerId,
                                            serviceId, solutionId, true, s3SolutionIdFallback));
                        });
                    } else {
                        if (s3SolutionIdFallback) {
                            // This is a misconfiguration but just in case
                            // lets just go to S3 and log an error saying to update the config map
                            // Using null is fine here. Since I am only creating this to get the key.
                            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(null);
                            String key = solutionIdUtils.generateS3Key(appName);
                            startupContextRx.log().warn(appName + " configmap misconfigured."
                                    + " s3SolutionIdFallback: true, TL_2564_REDIS_SOLUTION_ID:false."
                                    + " Recommended action is to turn on TL_2564_REDIS_SOLUTION_ID");
                            return getSolutionIdFromS3(startupContextRx, logger, key)
                                    .onErrorResumeNext(error -> {
                                        startupContextRx.log().error("Failed to obtain solution id from S3. "
                                                + "App will be use empty solution id", error);
                                        return Single.just(EMPTY);
                                    });
                        } else {
                            // Otherwise, send validateSolutionId with an empty String for the solution id
                            // An empty solution id means that validateSolutionId will use network-administration
                            // to get the solution id
                            return validateSolutionId(logger, eventClientRx, appName, ownerId,
                                    serviceId, EMPTY, false, false)
                                    .map(solutionId ->
                                            updateCache(solutionId, serviceId, appName, ownerId, processNetworkId));
                        }
                    }
                })
                .doOnEvent((ign, ex) -> {
                    logger.removeBusinessContext("s3SolutionIdFallback");
                    logger.removeBusinessContext("useRedisForSolutionIdLookup");
                    recordTimer(sample, GET_SOLUTION_ID_METRIC);
                });
    }

    private static Single<String> getSolutionIdInternal(ContextLogger logger,
                                                        EventClient eventClient,
                                                        String dataspace,
                                                        String serviceId,
                                                        String processNetworkId,
                                                        String appName,
                                                        String ownerId,
                                                        Boolean s3SolutionIdFallback) {
        ConfigurationClient configurationClient = getStartupContext().configuration();
        Map<String, Object> configMap = ((ConfigurationClientImpl) configurationClient).getConfigMap();

        // If the config map is non-null, then use the value in the config map if it is there
        boolean useRedisForSolutionIdLookup = (Objects.nonNull(configMap))
                && MapUtils.getBoolean(configMap, USE_REDIS_FOR_SOLUTION_ID_LOOKUP, true);

        logger.addBusinessContext("s3SolutionIdFallback", String.valueOf(s3SolutionIdFallback));
        logger.addBusinessContext("useRedisForSolutionIdLookup", String.valueOf(useRedisForSolutionIdLookup));

        if (useRedisForSolutionIdLookup) {
            // Create SolutionIdUtils instance
            return getTLRedisClient(logger).flatMap(tlRedisClient -> {
                String resolvedProcessNetworkId
                        = validateProcessNetwork(processNetworkId, appName, ownerId, s3SolutionIdFallback);
                // If there is a processNetwork first resolve it
                // This call will eventually be replaced by going to redis to get this information
                return getSolutionIdFromRedis(logger, dataspace, serviceId, resolvedProcessNetworkId,
                        appName, ownerId, tlRedisClient)
                        .onErrorResumeNext(ex ->
                                handleRedisError(ex, dataspace, s3SolutionIdFallback, logger,
                                        startupContext, appName, tlRedisClient))
                        .flatMap(solutionId -> validateSolutionId(logger, eventClient, appName, ownerId,
                                serviceId, solutionId, useRedisForSolutionIdLookup, s3SolutionIdFallback))
                        .map(solutionId -> {
                            logger.removeBusinessContext("s3SolutionIdFallback");
                            logger.removeBusinessContext("useRedisForSolutionIdLookup");
                            return solutionId;
                        });
            });
        }


        if (s3SolutionIdFallback) {
            // This is a misconfiguration but just in case
            // lets just go to S3 and log an error saying to update the config map
            // Using null is fine here. Since I am only creating this to get the key.
            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(null);
            String key = solutionIdUtils.generateS3Key(appName);
            startupContextRx.log().warn(appName + " configmap misconfigured."
                    + " s3SolutionIdFallback: true, TL_2564_REDIS_SOLUTION_ID:false."
                    + " Recommended action is to turn on TL_2564_REDIS_SOLUTION_ID");
            return getSolutionIdFromS3(startupContextRx, logger, key)
                    .onErrorResumeNext(error -> {
                        startupContextRx.log().error("Failed to obtain solution id from S3. "
                                + "App will be use empty solution id", error);
                        return Single.just(EMPTY);
                    })
                    .map(solutionId -> {
                        logger.removeBusinessContext("s3SolutionIdFallback");
                        logger.removeBusinessContext("useRedisForSolutionIdLookup");
                        return solutionId;
                    });
        }

        // Otherwise, send validateSolutionId with an empty String for the solution id
        // An empty solution id means that validateSolutionId will use network-administration to get the solution id
        return validateSolutionId(logger, eventClient, appName, ownerId,
                serviceId, EMPTY, useRedisForSolutionIdLookup, s3SolutionIdFallback)
                .map(solutionId -> updateCache(solutionId, serviceId, appName, ownerId, processNetworkId))
                .map(solutionId -> {
                    logger.removeBusinessContext("s3SolutionIdFallback");
                    logger.removeBusinessContext("useRedisForSolutionIdLookup");
                    return solutionId;
                });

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
     * @param tlRedisClient     - TLRedisClient
     * @return the solution id
     */
    public static Single<String> getSolutionIdFromRedis(ContextLogger logger,
                                                        String dataspace,
                                                        String serviceId,
                                                        String processNetworkId,
                                                        String appName,
                                                        String ownerId,
                                                        TLRedisClient tlRedisClient) {
        logger.debug("Getting solution id from redis with serviceId: " + serviceId
                + ", appName+Owner: " + appName + ownerId
                + ", processNetworkId: " + processNetworkId
                + ", dataspace: " + dataspace);

        var sample = Timer.start();
        try {
            // Create SolutionIdUtils instance
            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
            if (StringUtils.isNoneEmpty(processNetworkId, appName, ownerId)) {
                // Look in redis for the solution id using the processNetwork id, appName and OwnerId
                return solutionIdUtils
                        .getSolutionIdFromProcessNetworkId(logger, processNetworkId, appName, ownerId, dataspace)
                        .onErrorResumeNext(err -> {
                            // If there isn't a solutionId found in redis for this pnId|appName|ownerId key
                            // Try and use the appName and ownerId key
                            if (err instanceof KeyNotFoundException) {
                                logger.warn("No solutionId entry for processNetwork. Using appName|ownerId ");
                                return solutionIdUtils
                                        .getSolutionIdFromAppNameAndOwnerId(logger, appName, ownerId, dataspace);
                            } else {
                                String msg = "Failed to get solutionId by processNetworkId";
                                logger.error(msg, err);
                                Throwable throwable = (err instanceof ServiceTemporaryUnavailableException)
                                        ? new ServiceTemporaryUnavailableException(msg, err)
                                        : new SolutionIdLookupException(msg, err);
                                return Single.error(throwable);
                            }
                        });
            } else if (StringUtils.isNotEmpty(serviceId)) {
                // Look in redis for the solution id using the serviceId
                return solutionIdUtils.getSolutionIdFromServiceId(logger, serviceId, dataspace);
            } else if (StringUtils.isNoneEmpty(appName, ownerId)) {
                // Look in redis for the solution id using the appName + owner id
                return solutionIdUtils.getSolutionIdFromAppNameAndOwnerId(logger, appName, ownerId, dataspace);
            } else {
                return Single.error(
                        new SolutionIdLookupException("No appName, ownerId, serviceId or processNetworkId given"));
            }
        } finally {
            recordGetSolutionIdTimer(sample, "redis");
        }
    }

    /**
     * Helper function that returns the processNetworkId given as input ONLY if
     * 1. The processNetworkId, appName and OwnerId are all non-empty
     * 2. The processNetworkId is not a virtual processNetworkId (starts with a V)
     * Otherwise return an empty String. The empty string signifies the processNetworkId wont be used as part of the
     * solutionId lookup in redis
     * @param processNetworkId      - processNetworkId to resolve
     * @param appName               - appName
     * @param ownerId               - ownerId
     * @param s3SolutionIdFallback  - s3SolutionIdFallback
     * @return Single of String where the String is either the given processNetworkId or Empty String
     */
    public static String validateProcessNetwork(
            String processNetworkId, String appName, String ownerId, boolean s3SolutionIdFallback) {

        // If this is a base app (s3SolutionIdFallback is true) OR
        // If any of the processNetworkId, appName or OwnerId are empty OR
        // this is a virtual processNetworkId
        // Just return an empty string, no need to resolve this processNetworkId
        // This means we will use the APP_OWNER_SOLUTION_ASSOCIATION table
        if (s3SolutionIdFallback
                || StringUtils.isAnyEmpty(processNetworkId, appName, ownerId)
                || StringUtils.startsWith(processNetworkId, "V")) {
            return EMPTY;
        }
        // Otherwise we have a potential valid processNetworkId
        // We will use the PROCESSNETWORK_SOLUTION_ASSOCIATION table for the redis look
        return processNetworkId;
    }


    // Util
    /**
     * Handles any Single.error() that the redisClients.getValueFromKey returned.
     * If this app has s3SolutionIdFallback set to true, attempt to get solution id from S3
     * Else if this was a key not found exception return an empty String
     * Else return the error from redis (This is likely fatal for an app)
     *
     * @param err                       - throwable of the error we got back
     * @param dataspace                 - the dataspace
     * @param s3SolutionIdFallback      - s3SolutionIdFallback
     * @param tlContext                 - TLContext
     * @param appName                   - appName
     * @param tlRedisClient             - tlRedisClient
     * @return Returns either EMPTY string if error should be ignored, or the error received
     *
     */
    private static Single<String> handleRedisError(Throwable err,
                                                   String dataspace,
                                                   Boolean s3SolutionIdFallback,
                                                   ContextLogger logger,
                                                   TLContext tlContext,
                                                   String appName,
                                                   TLRedisClient tlRedisClient) {
        logger.debug("Received Error From Redis: " + err.getMessage());
        SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
        if (s3SolutionIdFallback) {
            String key = solutionIdUtils.generateS3Key(appName);
            return getSolutionIdFromS3(tlContext, logger, key)
                    .doOnSuccess(solutionId -> tlContext.log().info("Received solution id from S3: " + solutionId))
                    .onErrorResumeNext(error -> {
                        tlContext.log().error("Failed to obtain solution id from S3. "
                                + "App will be use empty solution id", error);
                        return Single.just(EMPTY);
                    });
        } else if (err instanceof KeyNotFoundException) {
            // check to see if a population was in progress
            return solutionIdUtils.getPopulationStatus(tlContext.log(), dataspace)
                    // if there was an issue trying to get the population status return failed
                    // as this will treat the solution id as empty
                    .onErrorResumeNext(ex -> Single.just(FAILED.value()))
                    // then handle the response, see method for more comments
                    .flatMap(response -> handleGetPopulationStatusResponse(response, tlContext.log()));
        } else {
            // If it failed for any other reason,
            // log the error, for debugging purposes if this is frequently logged (it shouldnt)
            tlContext.log().error(err.getMessage(), err);
            return Single.error(err);
        }
    }

    protected static Single<String> getSolutionIdFromS3(TLContext tlContext, ContextLogger logger, String key) {
        logger.debug("Getting solution id via S3 with relativeKey " + key);

        var sample = Timer.start();
        try {
            String targetApp = "network-administration";
            if (tlContext instanceof DnpContextRxImpl) {
                DnpContextRxImpl dnpContextRx = ((DnpContextRxImpl) tlContext);
                S3ClientRxImpl s3ClientRx = dnpContextRx.getS3NoPolicyClient(dnpContextBuilder.getVertx(),
                        dnpContextBuilder.getModuleContext(), dnpContextRx.getTokenClient(),
                        dnpContextRx.getRedisClient(), dnpContextRx, dnpContextRx.isLinking());
                return s3ClientRx.getUnmodeledObjectAsBytesForTargetApplication(S3TypeEnum.DYNAMIC, key, targetApp)
                        .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                        .toSingle();
            } else if (tlContext instanceof DnpContextImpl) {
                DnpContextImpl dnpContext = ((DnpContextImpl) tlContext);
                S3ClientImpl s3ClientRx = dnpContext.getS3NoPolicyClient(dnpContextBuilder.getVertx(),
                        dnpContextBuilder.getModuleContext(), dnpContext.getTokenClient(),
                        dnpContext.getRedisClient(), dnpContext, dnpContext.isLinking());
                return s3ClientRx.getUnmodeledObjectAsBytesForTargetApplication(S3TypeEnum.DYNAMIC, key, targetApp)
                        .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                        .toSingle();
            } else {
                return Single.error(new SolutionIdLookupException(
                        "Invalid TLContext. Failed to get solution id from S3"));
            }
        } finally {
            recordGetSolutionIdTimer(sample, "s3");
        }
    }

    private static Single<String> handleGetPopulationStatusResponse(String response, ContextLogger logger) {
        // If there was a population in progress, error with try again later error
        if (response.equalsIgnoreCase(IN_PROGRESS.value())) {
            logger.error("Solution Id Population in progress. Please try again later");
            return Single.error(new SolutionIdLookupException(
                    "Solution Id Population in progress. Please try again later"));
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
    private static Single<String> validateSolutionId(ContextLogger logger,
                                                    EventClientRx eventClientRx,
                                                    String appName,
                                                    String ownerId,
                                                    String serviceId,
                                                    String solutionId,
                                                    Boolean useRedisForSolutionIdLookup,
                                                    Boolean s3SolutionIdFallback) {
        var sample = Timer.start();
        try {
            if (StringUtils.isEmpty(solutionId)) {
                // ONLY use NOS to get the solution id if we didnt go to redis before,
                // AND this isnt a base app (s3SolutionIdFallback is true)
                if (!(useRedisForSolutionIdLookup || s3SolutionIdFallback)) {
                    return SolutionIdCache.getSolutionIdNOS(appName, ownerId, serviceId, eventClientRx, logger)
                            // if there was an error, return this to the user. This error is with getting
                            // the solution id from NOS NOT that there was no solution id
                            .onErrorResumeNext(ex -> Single.error(new SolutionIdLookupException(
                                    "Failed to get solution id from NOS. Reason: " + ex.getMessage(), ex)));
                } else {
                    return Single.just(EMPTY);
                }
            } else { // We got something back from Redis
                List<String> corruptionSolutionIds = List.of(BASE_SOLUTION_CORRUPTED, CUSTOMER_SOLUTION_CORRUPTED);
                // If the solution id is corrupted
                if (corruptionSolutionIds.contains(solutionId)) {
                    // This check is here to make sure NOS or other vital apps
                    // dont stop creating their startup calls if say the solution id isnt ready in redis
                    if (s3SolutionIdFallback) {
                        logger.error(appName + " has corrupted base solution. Contact NOS team immediately.");
                        return Single.just(EMPTY);
                    }
                    // The apps solution is corrupted. This error is fatal for an app.
                    return Single.error(new SolutionIdLookupException(
                            appName + " with owner id " + ownerId + " solution id corrupted: " + solutionId));
                } else if (solutionId.equals(NO_SOLUTION_FOUND)) { // If the solution id is NO_SOLUTION_FOUND
                    // return an empty string this was put into redis on purpose from NOS and is a valid use case
                    return Single.just(EMPTY);
                } else {
                    // This means that we found a valid solution id, use it to create the Solution Client Impl
                    return Single.just(solutionId);
                }
            }
        } finally {
            recordGetSolutionIdTimer(sample, "validate");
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
    private static Single<String> validateSolutionId(ContextLogger logger,
                                                    EventClient eventClient,
                                                    String appName,
                                                    String ownerId,
                                                    String serviceId,
                                                    String solutionId,
                                                    Boolean useRedisForSolutionIdLookup,
                                                    Boolean s3SolutionIdFallback) {
        if (StringUtils.isEmpty(solutionId)) {
            // ONLY use NOS to get the solution id if we didnt go to redis before,
            // AND this isnt a base app (s3SolutionIdFallback is true)
            if (!(useRedisForSolutionIdLookup || s3SolutionIdFallback)) {
                return SolutionIdCache.getSolutionIdNOS(appName, ownerId, serviceId, eventClient, logger)
                        // if there was an error, return this to the user. This error is with getting
                        // the solution id from NOS NOT that there was no solution id
                        .mapException(ex -> new SolutionIdLookupException(
                                "Failed to get solution id from NOS. Reason: " + ex.getMessage() , ex))
                        .toSingle();
            } else {
                // If we did go to redis, or this is a base app return an empty solution id
                return Single.just(EMPTY);
            }
        } else { // We got something back from Redis
            List<String> corruptionSolutionIds = List.of(BASE_SOLUTION_CORRUPTED, CUSTOMER_SOLUTION_CORRUPTED);
            // If the solution id is corrupted
            if (corruptionSolutionIds.contains(solutionId)) {
                // This check is here to make sure NOS or other vital apps
                // dont stop creating their startup calls if say the solution id isnt ready in redis
                if (s3SolutionIdFallback) {
                    logger.error(appName + " has corrupted base solution. Contact NOS team immediately.");
                    // Should add a metric here to do something loud
                    return Single.just(EMPTY);
                }
                // The customers solution is corrupted. This error is fatal for an app.
                return Single.error(new SolutionIdLookupException(
                        appName + " with owner id " + ownerId + " solution id corrupted: " + solutionId));
            } else if (solutionId.equals(NO_SOLUTION_FOUND)) { // If the solution id is NO_SOLUTION_FOUND
                // return an empty string this was put into redis on purpose from NOS and is a valid use case
                return Single.just(EMPTY);
            } else {
                // This means that we found a valid solution id, use it to create the Solution Client Impl
                return Single.just(solutionId);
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
        if (StringUtils.isNoneEmpty(processNetworkId, appName, ownerId)) {
            return generateCacheKey(appName, ownerId, processNetworkId);
        } else if (StringUtils.isNotEmpty(serviceId)) {
            return serviceId;
        } else if (StringUtils.isNoneEmpty(appName, ownerId)) {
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

    private static void recordGetSolutionIdTimer(Timer.Sample sample, String suffix) {
        recordTimer(sample, GET_SOLUTION_ID_METRIC + "." + suffix);
    }

    private static void recordTimer(Timer.Sample sample, String name) {
        Optional.ofNullable(metricRegistry).ifPresent(registry ->
                sample.stop(registry.timer(SolutionIdCache.class, name)));
    }
}