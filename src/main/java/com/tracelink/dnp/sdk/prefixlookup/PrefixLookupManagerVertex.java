package com.tracelink.dnp.sdk.prefixlookup;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.PrefixLookup;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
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
import java.util.List;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * The PrefixLookupManager implementation class based on vertx
 */
public class PrefixLookupManagerVertex implements PrefixLookupManager, PrefixLookup {

    private static final String REDIS_ROUTERING_HASH = "GLOBAL_ROUTERING_TABLE";
    private static final String REDIS_MESSAGE_ROUTERING_HASH = "GLOBAL_MESSAGE_ROUTING_TABLE";

    private TLRedisClient redisClient;
    private String redisServerAddr;
    private int redisServerPort;
    private Vertx vertx;
    private volatile boolean initialized = false;
    private ContextLogger contextLogger;

    /**
     * Contructor for PrefixLookupManagerVertex
     *
     * @param builder - PrefixLookupManagerVertexBuilder
     */
    private PrefixLookupManagerVertex(PrefixLookupManagerVertexBuilder builder) {
        this.redisServerAddr = builder.redisServerAddr;
        this.redisServerPort = builder.redisServerPort;
        this.vertx = builder.vertx;
        this.contextLogger = builder.contextLogger;
    }

    /**
     * asynchronously create redis client to initialize
     *
     * @return - PrefixLookupManager
     */
    public Single<PrefixLookupManager> initializeRedisClient() {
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
     * @param appName   - the application name
     * @param owner     - the application owner
     * @param eventName - the event name or for transition and condition events fromState:toState:objectType
     * @return the prefix value based on application name, owner and event name
     */
    @Override
    public Single<String> getPrefix(String appName, String owner, String eventName) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        String key = StringUtils.joinWith(COLON_DELIMITER, appName, owner, eventName);
        return getPrefix(key);
    }

    private Single<String> getPrefix(String key) {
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
     * Resolve the prefix and gen header
     * @param headerV2 - the starting header
     * @param logger - the logger
     * @return - Header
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
        logger.trace(String.format("Looking up prefix [%s]", key));

        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }

        logger.debug("looking up prefix for key: {}", key);
        var oldHeader =
                Single.fromCallable(() -> Triple.of(headerV2, key, prometheusKey));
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
                .doOnError(throwable -> logger.debug("Could not find any prefix for key [{}]", key));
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
     * lookup prefix from Redis for message handler
     *
     * @param appName        - the application name
     * @param owner          - the application owner
     * @param messageService - the target message service
     * @param messageType    - the target message type
     * @param isDecider      - whether is a decider or not
     * @return the prefix for message handler
     */
    @Override
    public Single<String> getMsgHandlerPrefix(String appName, String owner, String messageService,
                                              String messageType, boolean isDecider) {
        if (!initialized) {
            return Single.error(new TLRedisClientException("Prefix Lookup Manager not initialized."));
        }
        String key = StringUtils.joinWith(COLON_DELIMITER, appName, owner, messageService, messageType);
        return getMsgHandlerPrefix(key)
                .onErrorResumeNext(err -> {
                    if (!isDecider) {
                        contextLogger.warn("Could not find a prefix for owner {}", owner);
                        return Single.error(err);
                    } else {
                        // If it is a decider, will lookup for default decider
                        contextLogger.debug("Looking up default decider for owner {}", owner);
                        String defaultDeciderKey = StringUtils.joinWith(COLON_DELIMITER, appName, owner,
                                messageService, "*");
                        return getMsgHandlerPrefix(defaultDeciderKey);
                    }
                })
                .onErrorResumeNext(err -> {
                    // If the owner is already "00000000-0000-0000-0000-000000000000", stop for the further lookup
                    if (owner.equalsIgnoreCase(GlobalConstants.PROMETHEUS_OWNER_ID)) {
                        contextLogger.warn("Could not find a prefix for owner {}", owner);
                        return Single.error(err);
                    }
                    // If no prefix found, will lookup by using "00000000-0000-0000-0000-000000000000" as the owner
                    return getMsgHandlerPrefix(appName, GlobalConstants.PROMETHEUS_OWNER_ID, messageService,
                            messageType, isDecider);
                })
                .doOnError(throwable -> contextLogger.debug("Could not find a prefix for key {}", key));
    }

    /**
     * Look up hash REDIS_MESSAGE_ROUTERING_HASH from redis
     *
     * @param key - the key inside the hash
     * @return Single of prefix
     */
    private Single<String> getMsgHandlerPrefix(String key) {
        contextLogger.debug("looking up message handler prefix for key: {}", key);
        return redisClient.rxGetHashFieldValue(REDIS_MESSAGE_ROUTERING_HASH, key)
                .doOnSuccess(res -> contextLogger.debug("found key {} mapped to {}", key, res));
    }

    public static class PrefixLookupManagerVertexBuilder {
        private String redisServerAddr;
        private int redisServerPort;
        private Vertx vertx;
        private ContextLogger contextLogger;

        /**
         * Builder for PrefixLookupManagerVertex
         *
         * @param redisServerAddr - redis server address
         * @param redisServerPort - redis server port
         * @param vertx           - vertx
         * @param contextLogger   - the logger
         */
        public PrefixLookupManagerVertexBuilder(String redisServerAddr, int redisServerPort, Vertx vertx,
                                                ContextLogger contextLogger) {
            this.redisServerAddr = redisServerAddr;
            this.redisServerPort = redisServerPort;
            this.vertx = vertx;
            this.contextLogger = contextLogger;
        }

        public PrefixLookupManagerVertex build() {
            return new PrefixLookupManagerVertex(this);
        }
    }
}
