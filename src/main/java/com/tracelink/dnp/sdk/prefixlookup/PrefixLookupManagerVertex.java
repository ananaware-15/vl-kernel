package com.tracelink.dnp.sdk.prefixlookup;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.PrefixLookup;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.networkadministration.gettlregionresponsev1.NetworkAdministrationGetTlRegionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.gettlregionv1.NetworkAdministrationGetTlRegionV1;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.redisclient.api.TLRedisClient;
import com.tracelink.redisclient.exception.KeyNotFoundException;
import com.tracelink.redisclient.exception.TLRedisClientException;
import com.tracelink.redisclient.impl.TLRedisClientVertxImpl;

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
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * The PrefixLookupManager implementation class based on vertx
 */
public class PrefixLookupManagerVertex implements PrefixLookup {

    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";
    private static final String REDIS_HOME_REGION_ROUTING_HASH = "GLOBAL_HOME_REGION_ROUTING";
    private static final String REDIS_REGION_MAPPINGS_HASH = "GLOBAL_REGION_MAPPINGS";
    private static final String REDIS_GLOBAL_OLYMPUS_APPS_HASH = "GLOBAL_OLYMPUS_APPS";
    private static final String FORWARD_EVENT_PREFIX = "forward-event-";
    private static final String OLYMPUS_ENV_PREFIX = "olym";
    private static final String REGION_CONFIG_KEY = "region";
    private static final String DEFAULT_REGION = "us-east-1";

    // TODO replace with env variable
    private static final Map<String, String> OLYMPUS_ENV_MAPPINGS = Map.ofEntries(
            Map.entry("developvir", "olympus"),
            Map.entry("prod", "olympus"),
            Map.entry("valvir", "olympus"),
            Map.entry("devtest02", "olymtest02"),
            Map.entry("plattest02", "olymtest02"),
            Map.entry("devtest03", "olymtest03"),
            Map.entry("plattest03", "olymtest03"),
            Map.entry("devtest04", "olymtest04"),
            Map.entry("plattest04", "olymtest04")
    );

    private TLRedisClient redisClient;
    private String redisServerAddr;
    private int redisServerPort;
    private Vertx vertx;
    private final ModuleContext moduleContext;
    private volatile boolean initialized = false;

    /**
     * Contructor for PrefixLookupManagerVertex
     *
     * @param builder - PrefixLookupManagerVertexBuilder
     */
    private PrefixLookupManagerVertex(PrefixLookupManagerVertexBuilder builder) {
        this.redisServerAddr = builder.redisServerAddr;
        this.redisServerPort = builder.redisServerPort;
        this.vertx = builder.vertx;
        this.moduleContext = builder.moduleContext;
    }

    /**
     * asynchronously create redis client to initialize
     * @param contextLogger - the logger
     * @return - PrefixLookupManager
     */
    public Single<PrefixLookupManagerVertex> initializeRedisClient(ContextLogger contextLogger) {
        contextLogger.info("Creating redis client for " + redisServerAddr + ":" + redisServerPort);
        return TLRedisClientVertxImpl
                .builder(vertx)
                .withHost(redisServerAddr)
                .withPort(redisServerPort)
                .build()
                .rxInit()
                .doOnSuccess(client -> {
                    initialized = true;
                    redisClient = client;
                })
                .map(x -> this);
    }


    public String getRedisServerAddr() {
        return redisServerAddr;
    }

    public int getRedisServerPort() {
        return redisServerPort;
    }

    @Override
    public Single<List<String>> searchKeyByString(String match) {
        return redisClient.rxScan(REDIS_ROUTERING_HASH, match)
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
    public Single<String> getPrefix(String appName, String owner, String eventName, ContextLogger contextLogger) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        String key = StringUtils.joinWith(COLON_DELIMITER, appName, owner, eventName);
        return getPrefix(key, contextLogger);
    }

    private Single<String> getPrefix(String key, ContextLogger contextLogger) {
        contextLogger.debug("looking up prefix for key: {}", key);
        return redisClient.rxGetHashFieldValue(REDIS_ROUTERING_HASH, key)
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
            AtomicReference<String> currentRegion =
                    new AtomicReference<>((String) moduleContext.getConfigMap().get(REGION_CONFIG_KEY));

            if (StringUtils.isEmpty(currentRegion.get())) {
                logger.warn("App config for AWS Region not found, defaulting to " + DEFAULT_REGION);
                currentRegion.set(DEFAULT_REGION);
            }
            // Check home region routing table first to find home AWS Region of company
            return redisClient.rxGetHashFieldValue(REDIS_HOME_REGION_ROUTING_HASH, ownerId)
                    .observeOn(Schedulers.io())
                    .map(awsRegion -> {
                        if (currentRegion.get().equals(awsRegion)) {
                            String message =
                                    "Company is homed in current region, moving on to check for local event routes.";
                            logger.debug(message);
                            throw new NotFoundException(message);
                        } else {
                            return awsRegion;
                        }
                    })
                    // Check AWS Region -> TL Region mapping table to find associated TL Region
                    .flatMap(awsRegion -> redisClient.rxGetHashFieldValue(REDIS_REGION_MAPPINGS_HASH, awsRegion))
                    .map(EventUtils::prependFwdPrefix)
                    .map(prefix -> Pair.of(headerV2, prefix))
                    .doOnError(ex -> logger.debug("Separate Home Region/TL Region not found in Redis.", ex));
        }
    }

    private Single<String> getTlRegionFromNos(String ownerId, ContextLogger logger) {
        NetworkAdministrationGetTlRegionV1 request = new NetworkAdministrationGetTlRegionV1().withCompanyId(ownerId);
        return getTlRegionFromNos(request).map(NetworkAdministrationGetTlRegionResponseV1::getTlRegion)
                .doOnSuccess(region -> logger.debug("Retrieved TL Region from NOS: " + region))
                .doOnError(ex -> logger.debug(
                        "Failed to retrieve TL Region from NOS, will look for routes locally.", ex));
    }

    private Single<NetworkAdministrationGetTlRegionResponseV1> getTlRegionFromNos(
            NetworkAdministrationGetTlRegionV1 request) { // TODO replace with real call
        return Single.just(new NetworkAdministrationGetTlRegionResponseV1().withTlRegion("us-east-1"));
    }

    private String prependFwdPrefix(String suffix) {
        return FORWARD_EVENT_PREFIX + suffix;
    }

    /**
     * Resolve the prefix and gen header
     *
     * @param headerV2 - the starting header
     * @param logger   - the logger
     * @return Pair of updated header and prefix
     */
    public Single<Pair<HeadersInternalRequestHeaderV2, String>>
            resolvePrefix(final HeadersInternalRequestHeaderV2 headerV2, ContextLogger logger) {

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

        logger.debug("looking up local prefix for key: {}", key);
        var oldHeader = Single.fromCallable(() -> Triple.of(headerV2, key, prometheusKey));
        return Single.zip(oldHeader, redisClient.rxGetMultiHashFieldValue(REDIS_ROUTERING_HASH, keys), Pair::of)
                .observeOn(Schedulers.io())
                .doOnSuccess(pair -> {
                    var response = pair.getValue();
                    response.forEach((kkey, value) -> logger.debug("found key {} mapped to {}", kkey, value));
                })
                .map(pair -> {
                    var hdr = pair.getKey().getLeft();
                    var custKey = pair.getKey().getMiddle();
                    var promKey = pair.getKey().getRight();
                    var response = pair.getValue();
                    final String prefix;
                    final String owner;
                    if (!isEmpty(response.get(custKey))) {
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
                })
                .doOnError(throwable -> logger.debug("Could not find any local prefix for key [{}]", key));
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
            return Single.error(new TLRedisClientException(
                    "Currently in an Olympus environment. Bypassing Olympus prefix lookup."));
        } else {
            return redisClient.rxSetIsMember(REDIS_GLOBAL_OLYMPUS_APPS_HASH, appName)
                    .observeOn(Schedulers.io())
                    .map(isMember -> {
                        if (isMember) {
                            String currentEnv = EnvironmentUtils.getNamespace();
                            String olympusEnv = Optional.ofNullable(OLYMPUS_ENV_MAPPINGS.get(currentEnv))
                                    .orElse("olymtest03");
                            return Pair.of(headerV2, EventUtils.prependFwdPrefix(olympusEnv));
                        } else {
                            throw new KeyNotFoundException(appName);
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
     * @return List of keys and values for REDIS_ROUTERING_HASH
     */
    public Single<List<String>> getAllKeysAndValues() {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        return redisClient.rxHashGetAllKeyValues(REDIS_ROUTERING_HASH);
    }

    /**
     * Lookup prefix from Redis for message handler.
     * Retrieves all possible prefixes for the service, then goes through them in order and uses the first it finds.
     * Priority is prefix with ownerId, then ownerId with wildcard, then prometheus ID, then prometheus ID with wildcard
     * Also updates the corresponding ownerId on the DNPMessageHeaderInternal
     *
     * @param appName        - The application name
     * @param owner          - The application owner
     * @param messageService - The target message service
     * @param messageType    - The target message type
     * @param isDecider      - Whether is a decider or not
     * @param messageHeader  - Message header to record the ownerId on
     * @return the prefix for message handler
     */
    public Single<Pair<DNPMessageHeaderInternal, String>> getMsgHandlerPrefix(String appName, String owner,
                                                                              String messageService, String messageType,
                                                                              boolean isDecider,
                                                                              DNPMessageHeaderInternal messageHeader) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }

        boolean isOwnerPrometheus = PROMETHEUS_OWNER_ID.equals(owner);

        Map<String, String> prefixKeys = getMessagePrefixKeys(appName, owner, messageService, messageType,
                isOwnerPrometheus);

        return redisClient.rxGetMultiHashFieldValue(REDIS_MESSAGE_ROUTING_HASH, new ArrayList<>(prefixKeys.values()))
                .map(results -> {
                    String prefix;
                    if (!isOwnerPrometheus && !isEmpty(results.get(prefixKeys.get("ownerKey")))) {
                        prefix = results.get(prefixKeys.get("ownerKey"));
                        messageHeader.setOwnerId(owner);

                    } else if (!isOwnerPrometheus && isDecider
                            && !isEmpty(results.get(prefixKeys.get("ownerKeyWild")))) {
                        prefix = results.get(prefixKeys.get("ownerKeyWild"));
                        messageHeader.setOwnerId(owner);

                    } else if (!isEmpty(results.get(prefixKeys.get("promKey")))) {
                        prefix = results.get(prefixKeys.get("promKey"));
                        messageHeader.setOwnerId(PROMETHEUS_OWNER_ID);

                    } else if (isDecider && !isEmpty(results.get(prefixKeys.get("promKeyWild")))) {
                        prefix = results.get(prefixKeys.get("promKeyWild"));
                        messageHeader.setOwnerId(PROMETHEUS_OWNER_ID);

                    } else {
                        throw new KeyNotFoundException(REDIS_MESSAGE_ROUTING_HASH, prefixKeys.get("ownerKey"));
                    }

                    return Pair.of(messageHeader, prefix);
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
            keyMap.put("ownerKey", StringUtils.joinWith(COLON_DELIMITER, appName, owner, messageService, messageType));
            keyMap.put("ownerKeyWild", StringUtils.joinWith(COLON_DELIMITER, appName, owner, messageService, "*"));
        }
        keyMap.put("promKey", StringUtils
                .joinWith(COLON_DELIMITER, appName, PROMETHEUS_OWNER_ID, messageService, messageType));
        keyMap.put("promKeyWild", StringUtils
                .joinWith(COLON_DELIMITER, appName, PROMETHEUS_OWNER_ID, messageService, "*"));

        return keyMap;
    }

    public static class PrefixLookupManagerVertexBuilder {
        private String redisServerAddr;
        private int redisServerPort;
        private Vertx vertx;
        private ContextLogger contextLogger;
        private ModuleContext moduleContext;

        /**
         * Builder for PrefixLookupManagerVertex
         *
         * @param redisServerAddr - redis server address
         * @param redisServerPort - redis server port
         * @param vertx           - vertx
         * @param contextLogger   - the logger
         * @param moduleContext   - the module context
         */
        public PrefixLookupManagerVertexBuilder(String redisServerAddr, int redisServerPort, Vertx vertx,
                                                ContextLogger contextLogger, ModuleContext moduleContext) {
            this.redisServerAddr = redisServerAddr;
            this.redisServerPort = redisServerPort;
            this.vertx = vertx;
            this.contextLogger = contextLogger;
            this.moduleContext = moduleContext;
        }

        public PrefixLookupManagerVertex build() {
            return new PrefixLookupManagerVertex(this);
        }
    }
}
