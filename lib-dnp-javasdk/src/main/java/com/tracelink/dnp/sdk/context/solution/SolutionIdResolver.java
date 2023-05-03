package com.tracelink.dnp.sdk.context.solution;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.solutionid.SolutionIdUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.reactivex.Maybe;
import io.reactivex.Single;

import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.BASE_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.CUSTOMER_SOLUTION_CORRUPTED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationConstants.NO_SOLUTION_FOUND;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.FAILED;
import static com.tracelink.dnp.adminutils.solutionid.SolutionIdPopulationStatus.IN_PROGRESS;
import static org.apache.commons.lang3.StringUtils.EMPTY;


public class SolutionIdResolver {
    ContextLogger logger;
    boolean ignoreSolutionIdLookupException;

    public SolutionIdResolver(ContextLogger logger, boolean ignoreSolutionIdLookupExceptionception) {
        this.logger = logger;
        this.ignoreSolutionIdLookupException = ignoreSolutionIdLookupExceptionception;
    }

    /**
     * Get the solution id by appName and owner or by processNetwork id
     *
     * @param appName                           - App Name
     * @param ownerId                           - Owner ID
     * @param processNetworkId                  - Process Network ID
     * @param dataspace                         - Dataspace
     * @return The solution id
     */
    public Single<String> getSolutionId(String appName,
                                               String ownerId,
                                               String processNetworkId,
                                               String dataspace) {
        return getSolutionId(appName, ownerId, processNetworkId, EMPTY, dataspace);
    }

    /**
     * Get the solution id by service id
     * @param serviceId                         - Service Id
     * @param dataspace                         - Dataspace
     * @return The solution id
     */
    public Single<String> getSolutionId(String serviceId,
                                               String dataspace) {
        return getSolutionId(EMPTY, EMPTY, EMPTY, serviceId, dataspace);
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
     * @return The solution id
     */
    public Single<String> getSolutionId(String appName,
                                        String ownerId,
                                        String processNetworkId,
                                        String serviceId,
                                        String dataspace) {
        if (PropertiesUtils.isLocal()) {
            return Single.just(PropertiesUtils.getLocalSolutionId());
        } else {
            return getSolutionIdInternal(dataspace, serviceId,
                            processNetworkId, appName, ownerId).toSingle();
        }
    }

    private Maybe<String> getSolutionIdInternal(String dataspace,
                                                String serviceId,
                                                String processNetworkId,
                                                String appName,
                                                String ownerId) {
        logger.trace("ignore SolutionId lookup exception ? {}", ignoreSolutionIdLookupException);
        if (ignoreSolutionIdLookupException) {
            return getSolutionIdFromRedis(logger, dataspace, serviceId, processNetworkId, appName, ownerId)
                    .onErrorResumeNext(ex -> handleRedisError(ex, logger, ignoreSolutionIdLookupException))
                    .toMaybe()
                    .flatMap(solutionId ->
                            validateSolutionId(appName, ownerId, solutionId));
        } else {
            // Create SolutionIdUtils instance
            return getTLRedisClient().flatMapMaybe(tlRedisClient -> {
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
                        .flatMapMaybe(ign ->
                                getSolutionIdFromRedis(logger, dataspace, serviceId,
                                        processNetworkId, appName, ownerId)
                                        .onErrorResumeNext(ex -> handleRedisError(ex, logger,
                                                ignoreSolutionIdLookupException))
                                        .toMaybe()
                                        .flatMap(solutionId ->
                                                validateSolutionId(appName, ownerId, solutionId)));
            });
        }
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
    public Single<String> getSolutionIdFromRedis(ContextLogger logger,
                                                        String dataspace,
                                                        String serviceId,
                                                        String processNetworkId,
                                                        String appName,
                                                        String ownerId) {
        // Create redis client instance
        return getTLRedisClient().flatMap(tlRedisClient -> {
            logger.debug("Getting solution id from redis with serviceId: " + serviceId
                    + ", appName+Owner: " + appName + ownerId
                    + ", processNetworkId: " + processNetworkId
                    + ", dataspace: " + dataspace);
            // Create SolutionIdUtils instance
            SolutionIdUtils solutionIdUtils = new SolutionIdUtils(tlRedisClient);
            if (StringUtils.isNotEmpty(processNetworkId)) {
                // Look in redis for the solution id using the processNetwork id
                return solutionIdUtils.getSolutionIdFromProcessNetworkId(logger, processNetworkId, dataspace);
            }
            else if (StringUtils.isNotEmpty(serviceId)) {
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
    private Single<String> handleRedisError(Throwable err,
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

    private Single<String> handleGetPopulationStatusResponse(String response, ContextLogger logger) {
        // If there was a population in progress, error with try again later error
        if (response.equalsIgnoreCase(IN_PROGRESS.value())) {
            logger.error("Solution Id Population in progress");
            return Single.error(new SolutionIdLookupException("Solution Id Population in progress "
                    + "please try again later"));
        } else { // Otherwise return empty string, we couldnt find your solution id
            logger.debug("No solution id population in progress. Return empty string");
            return Single.just(EMPTY);
        }
    }

    /**
     * Validates the String that we got back from Redis. This is successful redis response.
     * But solution id value may be corrupted or empty.
     * @param appName                           - App Name
     * @param ownerId                           - Owner ID
     * @param solutionId                        - Solution ID
     * @return Maybe of type String, can be equal to solutionId, empty, or a SolutionIdLookupException
     */
    private Maybe<String> validateSolutionId(String appName, String ownerId, String solutionId) {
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
        } else if (solutionId.equals(NO_SOLUTION_FOUND)
                || solutionId.isEmpty()) { // If the solution id is NO_SOLUTION_FOUND or empty
            // return an empty string this was put into redis on purpose from NOS and is a valid use case
            return Maybe.just(EMPTY);
        } else {
            // This means that we found a valid solution id, use it to create the Solution Client Impl
            return Maybe.just(solutionId);
        }
    }

    private Single<TLRedisClient> getTLRedisClient() {
        return TLRedisClientRegistry.getProvider().getClient(new TLRedisClientConfig().withLogger(logger))
                .doOnError(error -> logger.error("Unable to get Redis client: ", error));
    }
}