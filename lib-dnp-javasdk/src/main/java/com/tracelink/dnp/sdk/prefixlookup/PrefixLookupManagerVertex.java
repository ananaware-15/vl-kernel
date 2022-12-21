package com.tracelink.dnp.sdk.prefixlookup;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.PrefixLookup;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.adminutils.redis.TLRedisClientConfig;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.redis.exception.TLRedisClientException;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * The PrefixLookupManager implementation class based on vertx
 */
public class PrefixLookupManagerVertex implements PrefixLookup {

    private static final String EVENT_ROUTING_HASH = "EVENT_ROUTING_TABLE:";
    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static final String REDIS_WORKFLOW_ROUTING_HASH = "WORKFLOW_ROUTES_TABLE";
    private static final String REDIS_HOME_REGION_ROUTING_HASH = "HOME_REGION_ROUTING";
    private static final String REDIS_REGION_MAPPINGS_HASH = "GLOBAL_REGION_MAPPINGS";
    private static final String REDIS_GLOBAL_OLYMPUS_APPS_HASH = "GLOBAL_OLYMPUS_APPS";
    private static final String OLYMPUS_ENV_PREFIX = "olym";
    private static final String REGION_CONFIG_KEY = "region";
    private static final String OLYMPUS_ENV_NAME_KEY = "olympus";
    private static final String DEFAULT_REGION = "us-east-1";
    public static final String OWNER_KEY = "ownerKey";
    public static final String OWNER_KEY_WILD = "ownerKeyWild";
    public static final String PROM_KEY = "promKey";
    public static final String PROM_KEY_WILD = "promKeyWild";

    private final String host;
    private final int port;
    private final Vertx vertx;
    private final ContextLogger logger;
    private TLRedisClient redisClient;
    private final Map<String, Object> configMap;
    private volatile boolean initialized;

    public static PrefixLookupManagerVertex build(Vertx vertx, ContextLogger logger, Map<String, Object> configMap) {
        return build(RedisEnvironment.getRedisAddr(), RedisEnvironment.getRedisPort(), vertx, logger, configMap);
    }

    public static PrefixLookupManagerVertex build(String host,
                                                  int port,
                                                  Vertx vertx,
                                                  ContextLogger logger,
                                                  Map<String, Object> configMap) {
        return new PrefixLookupManagerVertex(host, port, vertx, logger, configMap);
    }

    /**
     * Only used by unit test.
     */
    static PrefixLookupManagerVertex blockingBuild(String host,
                                                   int port,
                                                   Vertx vertx,
                                                   ContextLogger logger,
                                                   Map<String, Object> configMap) {
        TLRedisClientConfig redisClientConfig = new TLRedisClientConfig()
                .withHost(host)
                .withPort(port)
                .withVertx(vertx)
                .withLogger(logger);

        TLRedisClient redisClient = TLRedisClientRegistry.getProvider().getClient(redisClientConfig).blockingGet();
        return new PrefixLookupManagerVertex(host, port, vertx, logger, configMap, redisClient);
    }

    private PrefixLookupManagerVertex(String host,
                                      int port,
                                      Vertx vertx,
                                      ContextLogger logger,
                                      Map<String, Object> configMap) {
        this(host, port, vertx, logger, configMap, null);
    }

    private PrefixLookupManagerVertex(String host,
                                      int port,
                                      Vertx vertx,
                                      ContextLogger logger,
                                      Map<String, Object> configMap,
                                      TLRedisClient redisClient) {
        this.host = host;
        this.port = port;
        this.vertx = vertx;
        this.logger = logger;
        this.configMap = configMap;
        this.redisClient = redisClient;
        this.initialized = Objects.nonNull(redisClient);
    }

    private static Map<String, String> addWorkflowEvents(Map<String, String> events,
                                                         Map<String, String> workflowEvents) {
        events.putAll(workflowEvents.entrySet().stream()
                .filter(entry -> StringUtils.isNotEmpty(entry.getValue()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue)));
        return events;
    }

    public String getRedisServerAddr() {
        return host;
    }

    public int getRedisServerPort() {
        return port;
    }

    /**
     * asynchronously create redis client to initialize
     *
     * @return - PrefixLookupManager
     */
    public Single<PrefixLookupManagerVertex> initializeRedisClient() {
        return RedisClientHolder.getInstance(host, port, vertx)
                .init()
                .doOnSuccess(client -> {
                    initialized = true;
                    redisClient = client;
                })
                .map(x -> this);
    }

    @Override
    public Single<List<String>> searchKeyByString(String match) {
        return redisClient.rxScan(REDIS_ROUTERING_HASH, match, logger)
                .map(stringStringMap -> new ArrayList<>(stringStringMap.keySet()));
    }

    /**
     * lookup prefix from Redis based on appName, owner and eventName
     *
     * @param appName       - the application name
     * @param owner         - the application owner
     * @param eventName     - the event name or for transition and condition events fromState:toState:objectType
     * @param contextLogger - the logger
     * @return the prefix value based on application name, owner and event name
     */
    public Single<String> getEventPrefix(String appName, String owner, String eventName, ContextLogger contextLogger) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        String key = StringUtils.joinWith(COLON_DELIMITER, appName, eventName);
        String oldKey = StringUtils.joinWith(COLON_DELIMITER, appName, owner, eventName);
        return getPrefixFromRedis(key, owner, contextLogger, true)
                .filter(StringUtils::isNotBlank)
                .toSingle()
                .onErrorResumeNext(getPrefixFromRedis(oldKey, owner ,contextLogger, false));
    }

    private Single<String> getPrefixFromRedis(String key, String companyId,
                                              ContextLogger contextLogger, boolean newTable) {
        contextLogger.debug("looking up prefix for key: {} and owner {}", key, companyId);
        return newTable ? redisClient.rxGetHashFieldValue(EVENT_ROUTING_HASH + companyId, key, contextLogger)
                .doOnSuccess(res -> contextLogger.debug("found key {} mapped to {}", key, res))
                : redisClient.rxGetHashFieldValue(REDIS_ROUTERING_HASH, key, contextLogger)
                .doOnSuccess(res -> contextLogger.debug("found key {} mapped to {}", key, res));
    }

    private static String getKey(HeadersInternalRequestHeaderV2 headerV2) {
        var appName = headerV2.getContext().getAppName();
        var owner = headerV2.getContextualOwner();
        var eventName = headerV2.getEventName();
        return StringUtils.joinWith(COLON_DELIMITER, appName, owner, eventName);
    }

    private static String getPrometheusKey(HeadersInternalRequestHeaderV2 headerV2) {
        var appName = headerV2.getContext().getAppName();
        var eventName = headerV2.getEventName();
        return StringUtils.joinWith(COLON_DELIMITER, appName, PROMETHEUS_OWNER_ID, eventName);
    }

    /**
     * Attempt to resolve the prefix for forwarding to a different region by checking Redis tables.
     *
     * @param headerV2 - the starting header
     * @param logger   - the logger
     * @return Pair of header and prefix
     */
    public Single<Pair<HeadersInternalRequestHeaderV2, String>> resolveTlRegionPrefixViaRedis(
            HeadersInternalRequestHeaderV2 headerV2, ContextLogger logger) {

        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        String ownerId = headerV2.getContext().getOwnerId();

        if (PROMETHEUS_OWNER_ID.equals(ownerId)) {
            String message = "Owner is Prometheus, skipping region lookup.";
            logger.debug(message);
            return Single.error(new NotFoundException(message));
        } else {
            // Check home region routing table first to find home AWS Region of company
            return redisClient.rxGetHashFieldValue(REDIS_HOME_REGION_ROUTING_HASH, ownerId, logger)
                    // Check TL Region -> AWS Region mapping table to find associated AWS Region
                    .flatMap(tlRegion -> redisClient.rxGetHashFieldValue(REDIS_REGION_MAPPINGS_HASH, tlRegion, logger)
                            .doOnError(ex -> logger.warn(
                                    "Failed to find AWS Region associated with TL Region " + tlRegion, ex))
                            .map(awsRegion -> Pair.of(tlRegion, awsRegion)))
                    .flatMap(tlRegionAndAwsRegion -> {
                        String tlRegion = tlRegionAndAwsRegion.getLeft();
                        String awsRegion = tlRegionAndAwsRegion.getRight();
                        String currentAwsRegion = (String) configMap.get(REGION_CONFIG_KEY);

                        if (StringUtils.isEmpty(currentAwsRegion)) {
                            logger.warn("App config for AWS Region not found, defaulting to " + DEFAULT_REGION);
                            currentAwsRegion = DEFAULT_REGION;
                        }
                        if (currentAwsRegion.equals(awsRegion)) {
                            String message =
                                    "Company is homed in current region, moving on to check for local event routes.";
                            logger.debug(message);
                            return Single.error(new NotFoundException(message));
                        } else {
                            return Single.just(tlRegion);
                        }
                    })
                    .map(EventUtils::formatFwdPrefix)
                    .map(prefix -> Pair.of(headerV2, prefix))
                    .doOnError(ex -> logger.debug("Failed to resolve TL Region prefix.", ex));
        }
    }

    /**
     * Retrieve the TL Region mapped to the provided AWS Region.
     *
     * @param awsRegion - the AWS Region
     * @param logger    - the logger
     * @return the TL Region
     */
    public Single<String> getTlRegionFromRedis(String awsRegion, ContextLogger logger) {
        return redisClient.rxGetHashFieldValue(REDIS_REGION_MAPPINGS_HASH, awsRegion, logger);
    }

    /**
     * Determine whether a route exists for the given header values.
     *
     * @param headerV2 - Event header
     * @param logger   - Context logger
     * @return True if the route exists; false otherwise
     */
    public Single<Boolean> hasEventRoute(HeadersInternalRequestHeaderV2 headerV2, ContextLogger logger) {
        return resolvePrefix(headerV2, logger)
                .map(ign -> true)
                .onErrorResumeNext(ex -> Single.just(false));
    }

    /**
     * Resolve the prefix and gen header
     *
     * @param headerV2 - the starting header
     * @param logger   - the logger
     * @return Pair of updated header and prefix
     */
    public Single<Pair<HeadersInternalRequestHeaderV2, String>> resolvePrefix(
            final HeadersInternalRequestHeaderV2 headerV2,
            ContextLogger logger) {

        var key = getKey(headerV2);
        var prometheusKey = getPrometheusKey(headerV2);
        List<String> keys = Lists.newArrayList(key);

        if (isEmpty(headerV2.getContextualOwner())
                || !headerV2.getContextualOwner().equalsIgnoreCase(PROMETHEUS_OWNER_ID)) {
            keys.add(prometheusKey);
        }
        logger.trace(String.format("Looking up local prefix [%s]", key));

        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }

        logger.debug("looking up prefix for key: {}", key);
        var oldHeader =
                Single.fromCallable(() -> Triple.of(headerV2, key, prometheusKey));
        return Single.zip(oldHeader, getEventRoutes(headerV2, keys, logger), Pair::of)
                .observeOn(Schedulers.io())
                .doOnSuccess(pair -> pair.getValue()
                        .forEach((rkey, value) -> logger.debug("found key {} mapped to {}", rkey, value)))
                .map(this::mapResponse)
                .doOnError(throwable -> logger.debug("Could not find any local prefix for key [{}]", key));
    }

    private Pair<HeadersInternalRequestHeaderV2, String> mapResponse(Pair<Triple<HeadersInternalRequestHeaderV2,
            String, String>, Map<String, String>> pair) {
        HeadersInternalRequestHeaderV2 hdr = pair.getKey().getLeft();
        String custKey = pair.getKey().getMiddle();
        String promKey = pair.getKey().getRight();
        Map<String, String> response = pair.getValue();
        String newCustKey = convertHeaderToKey(hdr);
        final String prefix;
        final String owner;
        if (!isEmpty(extractPrefixFromResponse(response, newCustKey, hdr.getContextualOwner()))) {
            owner = hdr.getContextualOwner();
            prefix = extractPrefixFromResponse(response, newCustKey, hdr.getContextualOwner());
        } else if (!isEmpty(extractPrefixFromResponse(response, newCustKey, PROMETHEUS_OWNER_ID))) {
            owner = PROMETHEUS_OWNER_ID;
            prefix = extractPrefixFromResponse(response, newCustKey, PROMETHEUS_OWNER_ID);
        } else if (!isEmpty(response.get(custKey))) {
            owner = hdr.getContextualOwner();
            prefix = response.get(custKey);
        } else if (!isEmpty(response.get(promKey))) {
            owner = PROMETHEUS_OWNER_ID;
            prefix = response.get(promKey);
        } else {
            throw new KeyNotFoundException(REDIS_ROUTERING_HASH, custKey);
        }
        HeaderContextV2 context = hdr.getContext();
        context.setOwnerId(owner);
        return Pair.of(hdr.withContext(context), prefix);
    }

    private String extractPrefixFromResponse(Map<String, String> response, String newCustKey, String contextualOwner) {
        return response.get(contextualOwner + ":" + newCustKey);
    }

    /**
     * Attempt to resolve the prefix for forwarding to the local Olympus environment.
     *
     * @param headerV2 = the starting header
     * @param logger   - the logger
     * @return Pair of header and prefix
     */
    public Single<Pair<HeadersInternalRequestHeaderV2, String>> resolveOlympusPrefix(
            HeadersInternalRequestHeaderV2 headerV2, ContextLogger logger) {

        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        String appName = headerV2.getContext().getAppName();
        if (EnvironmentUtils.getNamespace().startsWith(OLYMPUS_ENV_PREFIX)) {
            return Single.error(new NotFoundException(
                    "Currently in an Olympus environment. Bypassing Olympus prefix lookup."));
        } else {
            // Check to see if events should be forwarded to Olympus for appName in header
            return redisClient.rxSetIsMember(REDIS_GLOBAL_OLYMPUS_APPS_HASH, appName, logger)
                    .flatMap(isMember -> {
                        if (isMember) {
                            String olympusEnv = (String) configMap.get(OLYMPUS_ENV_NAME_KEY);
                            if (StringUtils.isEmpty(olympusEnv)) {
                                String message = "App config for Olympus Env not found, please check configuration.";
                                return Single.error(new NotFoundException(message));
                            }
                            return Single.just(Pair.of(headerV2, EventUtils.formatFwdPrefix(olympusEnv)));
                        } else {
                            return Single.error(new KeyNotFoundException(appName));
                        }
                    })
                    .doOnSuccess(headerAndPrefix ->
                            logger.debug("Found prefix in Olympus table: " + headerAndPrefix.getRight()))
                    .doOnError(ex -> logger.debug("Failed to find prefix in Olympus table for app " + appName, ex));
        }
    }

    /**
     * Helper method to return all keys and values for debugging
     *
     * @param contextLogger Logger Instance
     * @return List of keys and values for REDIS_ROUTERING_HASH
     */
    public Single<List<String>> getAllKeysAndValues(ContextLogger contextLogger) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        return redisClient.rxHashGetAllKeyValues(REDIS_ROUTERING_HASH, contextLogger);
    }

    /**
     * Lookup prefix from Redis for message handler.
     * Retrieves all possible prefixes for the service, then goes through them in order and uses the first it finds.
     * Priority is prefix with ownerId, then ownerId with wildcard, then prometheus ID, then prometheus ID with wildcard
     *
     * @param appName             - The application name
     * @param owner               - The application owner
     * @param messageService      - The target message service
     * @param messageType         - The target message type
     * @param messageClass        - MessageClass for type
     * @param moduleContextPrefix - prefix associated with the module context
     * @param defaultOwner        - Owner id that would be used for default error message handler.
     * @return the pair of prefix for message handler and owner id
     */
    public Single<Pair<String, String>> getMsgHandlerPrefix(String appName, String owner,
                                                            String messageService, String messageType,
                                                            MPFMessageClass messageClass, String moduleContextPrefix,
                                                            String defaultOwner) {
        boolean isDecider = DeciderMessageUtils.isDeciderMessageClass(messageClass);
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }

        boolean isOwnerPrometheus = PROMETHEUS_OWNER_ID.equals(owner);

        Map<String, String> prefixKeys = getMessagePrefixKeys(appName, owner, messageService, messageType,
                isOwnerPrometheus);

        List<String> values = new ArrayList<>(prefixKeys.values());
        return redisClient.rxGetMultiHashFieldValue(REDIS_MESSAGE_ROUTING_HASH, values, logger)
                .map(results -> {
                    String prefix;
                    String ownerId;
                    if (!isOwnerPrometheus && !isEmpty(results.get(prefixKeys.get(OWNER_KEY)))) {
                        prefix = results.get(prefixKeys.get(OWNER_KEY));
                        ownerId = owner;

                    } else if (!isOwnerPrometheus && isDecider
                            && !isEmpty(results.get(prefixKeys.get(OWNER_KEY_WILD)))) {
                        prefix = results.get(prefixKeys.get(OWNER_KEY_WILD));
                        ownerId = owner;

                    } else if (!isEmpty(results.get(prefixKeys.get(PROM_KEY)))) {
                        prefix = results.get(prefixKeys.get(PROM_KEY));
                        ownerId = PROMETHEUS_OWNER_ID;

                    } else if (isDecider && !isEmpty(results.get(prefixKeys.get(PROM_KEY_WILD)))) {
                        prefix = results.get(prefixKeys.get(PROM_KEY_WILD));
                        ownerId = PROMETHEUS_OWNER_ID;

                    } else if (DeciderMessageUtils.isMessageFlowClass(messageClass)) {
                        prefix = moduleContextPrefix;
                        ownerId = defaultOwner;

                    } else {
                        throw new KeyNotFoundException(REDIS_MESSAGE_ROUTING_HASH,
                                prefixKeys.get(isOwnerPrometheus ? PROM_KEY : OWNER_KEY));
                    }

                    return Pair.of(prefix, ownerId);
                });
    }

    /**
     * Get the prefix for an error message handler.
     *
     * @param appName Application name
     * @param owner Owner ID
     * @param messageService Message service defined on incoming message
     * @param moduleContextPrefix prefix associated with the module context
     * @param defaultErrorMessageHandlerOwner Owner id that would be used for default error message handler.
     * @return Single with a pair of prefix and owner
     */
    public Single<Pair<String, String>> getErrorMsgHandlerPrefix(String appName, String owner, String messageService,
                                                                 String moduleContextPrefix,
                                                                 String defaultErrorMessageHandlerOwner) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        boolean isOwnerPrometheus = PROMETHEUS_OWNER_ID.equals(owner);
        Map<String, String> prefixKeys = getErrorMessagePrefixKeys(appName, owner, messageService, isOwnerPrometheus);
        List<String> values = new ArrayList<>(prefixKeys.values());
        return redisClient.rxGetMultiHashFieldValue(REDIS_MESSAGE_ROUTING_HASH, values, logger)
                .map(results -> {
                    String prefix;
                    String ownerId;
                    if (!isOwnerPrometheus && !isEmpty(results.get(prefixKeys.get(OWNER_KEY)))) {
                        prefix = results.get(prefixKeys.get(OWNER_KEY));
                        ownerId = owner;
                    } else if (!isEmpty(results.get(prefixKeys.get(PROM_KEY)))) {
                        prefix = results.get(prefixKeys.get(PROM_KEY));
                        ownerId = PROMETHEUS_OWNER_ID;
                    } else {
                        prefix = moduleContextPrefix;
                        ownerId = defaultErrorMessageHandlerOwner;
                    }
                    return Pair.of(prefix, ownerId);
                });
    }

    /**
     * Builds map of keys for a redis prefix retrieval.
     *
     * @param appName        Name of the app
     * @param owner          Contextual Owner from the message
     * @param messageService Service from the message
     * @param messageType    Type from the message
     * @return Map of identifiers and redis keys
     */
    private Map<String, String> getMessagePrefixKeys(String appName, String owner, String messageService,
                                                     String messageType, boolean isOwnerPrometheus) {
        Map<String, String> keyMap = new HashMap<>();
        if (!isOwnerPrometheus) {
            keyMap.put(OWNER_KEY, StringUtils.joinWith(COLON_DELIMITER, appName, owner, messageService, messageType));
            keyMap.put(OWNER_KEY_WILD, StringUtils.joinWith(COLON_DELIMITER, appName, owner, messageService,
                    DEFAULT_DECIDER_MESSAGE_TYPE));
        }
        keyMap.put(PROM_KEY, StringUtils
                .joinWith(COLON_DELIMITER, appName, PROMETHEUS_OWNER_ID, messageService, messageType));
        keyMap.put(PROM_KEY_WILD, StringUtils
                .joinWith(COLON_DELIMITER, appName, PROMETHEUS_OWNER_ID, messageService,
                        DEFAULT_DECIDER_MESSAGE_TYPE));

        return keyMap;
    }

    /**
     * Builds map of keys for redis prefix retrieval for error messages.
     *
     * @param appName        Name of the app
     * @param owner          Contextual Owner from the message
     * @param messageService Service from the message
     * @param isOwnerPrometheus boolean indicating whether owner is prometheus or not
     * @return Map of identifiers and redis keys
     */
    private Map<String, String> getErrorMessagePrefixKeys(String appName, String owner, String messageService,
                                                          boolean isOwnerPrometheus) {
        Map<String, String> keyMap = new HashMap<>();
        if (!isOwnerPrometheus) {
            keyMap.put(OWNER_KEY, StringUtils.joinWith(COLON_DELIMITER, appName, owner, messageService,
                    MPF_DECIDER_ERROR_MESSAGE_TYPE));
        }
        keyMap.put(PROM_KEY, StringUtils.joinWith(COLON_DELIMITER, appName, PROMETHEUS_OWNER_ID, messageService,
                MPF_DECIDER_ERROR_MESSAGE_TYPE));

        return keyMap;
    }

    /**
     * Gets all event routes from the tables.
     *
     * @param headerV2 - the starting header
     * @param keys     - keys
     * @param logger   - context logger
     * @return Full list of event routes
     */
    private Single<Map<String, String>> getEventRoutes(HeadersInternalRequestHeaderV2 headerV2,
                                                       List<String> keys, ContextLogger logger) {
        String owner = StringUtils.isEmpty(headerV2.getContextualOwner()) ? PROMETHEUS_OWNER_ID :
                headerV2.getContextualOwner();
        String newKey = convertHeaderToKey(headerV2);
        return Single.zip(redisClient.rxGetMultiHashFieldValue(EVENT_ROUTING_HASH + owner,
                List.of(newKey), logger)
                        .map(resp -> setPrefixWithOwner(resp, owner))
                        .filter(resp -> resp.values().stream().anyMatch(StringUtils::isNotBlank))
                        .toSingle()
                        .onErrorResumeNext(err -> redisClient.rxGetMultiHashFieldValue(EVENT_ROUTING_HASH
                                + PROMETHEUS_OWNER_ID, List.of(newKey), logger)
                                .map(resp -> setPrefixWithOwner(resp, PROMETHEUS_OWNER_ID)))
                        .filter(resp -> resp.values().stream().anyMatch(StringUtils::isNotBlank))
                        .toSingle()
                        .doOnError(err -> logger.warn("Event route {} not found in new routing table: {}", newKey,
                                EVENT_ROUTING_HASH + owner))
                        .onErrorResumeNext(err -> redisClient
                                .rxGetMultiHashFieldValue(REDIS_ROUTERING_HASH, keys, logger)
                                .doOnError(error -> keys.forEach(key ->
                                        logger.error("Event route {} not found in old table {}", key,
                                                REDIS_ROUTERING_HASH)))
                                .doOnSuccess(response -> keys.forEach(key -> logger
                                        .debug("Event route found in old table: " + response.get(key))))),
                redisClient.rxGetMultiHashFieldValue(REDIS_WORKFLOW_ROUTING_HASH, keys, logger),
                PrefixLookupManagerVertex::addWorkflowEvents);
    }

    private Map<String, String> setPrefixWithOwner(Map<String, String> resp, String owner) {
        return resp.entrySet().stream()
                .collect(Collectors.toMap(entry -> owner + ":" + entry.getKey(), Map.Entry::getValue));
    }

    private String convertHeaderToKey(HeadersInternalRequestHeaderV2 headerV2) {
        String appName = headerV2.getContext().getAppName();
        String eventName = headerV2.getEventName();
        return StringUtils.joinWith(COLON_DELIMITER, appName, eventName);
    }
}
