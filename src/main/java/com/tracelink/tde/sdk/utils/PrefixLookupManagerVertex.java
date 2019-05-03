package com.tracelink.tde.sdk.utils;

import com.tracelink.redisclient.TLRedisClient;
import com.tracelink.redisclient.api.RedisClient;
import com.tracelink.tde.api.context.PrefixLookupManager;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Vertx;

public class PrefixLookupManagerVertex implements PrefixLookupManager {

    private static final String DELIMITER = ":";
    private RedisClient redisClient;
    private String redisServerAddr;
    private int redisServerPort;
    private Vertx vertx;

    protected final Logger logger = LoggerFactory.getLogger(PrefixLookupManagerVertex.class);

    /**
     * Contructor for PrefixLookupManagerVertex
     * @param builder   - PrefixLookupManagerVertexBuilder
     */
    private PrefixLookupManagerVertex(PrefixLookupManagerVertexBuilder builder) {
        this.redisServerAddr = builder.redisServerAddr;
        this.redisServerPort = builder.redisServerPort;
        this.vertx = builder.vertx;
        logger.info("Creating redis client for " + redisServerAddr + ":" + redisServerPort);
        redisClient = TLRedisClient
                .builder(vertx)
                .withHost(redisServerAddr)
                .withPort(redisServerPort)
                .build()
                .rxInit()
                .blockingGet();
    }


    public String getRedisServerAddr() {
        return redisServerAddr;
    }

    public int getRedisServerPort() {
        return redisServerPort;
    }

    public static class PrefixLookupManagerVertexBuilder {
        private String redisServerAddr;
        private int redisServerPort;
        private Vertx vertx;

        public PrefixLookupManagerVertexBuilder (String redisServerAddr, int redisServerPort, Vertx vertx) {
            this.redisServerAddr = redisServerAddr;
            this.redisServerPort = redisServerPort;
            this.vertx = vertx;
        }

        public PrefixLookupManagerVertex build() {
            return new PrefixLookupManagerVertex(this);
        }
    }

    public Single<String> getPrefix(String appName, String owner, String eventName) {
        String key = appName + DELIMITER +  owner + DELIMITER + eventName;
        logger.debug("looking up prefix for key: " + key);
        return redisClient.rxGetKey(key);
    }
}
