package com.tracelink.dnp.sdk.utils;

import com.google.common.base.Strings;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Objects;

import static java.lang.String.format;

/**
 * Helper class to store initial settings for when the application comes up
 */
public class InitialSettings {
    private static final String INITIAL_LICENSE_PLATE = new LogLicensePlate(null).get();
    private static final String INITIAL_OUTBOUND_DATASPACE_CONFIG_NAME = "initialOutboundDataSpace";
    private static final String INITIAL_INTERNAL_DATASPACE_CONFIG_NAME = "initialInternalDataSpace";
    private static final String INITIAL_OWNER_CONFIG_NAME = "initialOwner";
    private static final Long DEFAULT_POLICY_LOADER_INTERVAL_MS = 60 * 1000L;
    private static final Integer DEFAULT_OPA_CLIENT_PORT = 8181;
    private Map<String, Object> moduleConfigMap;
    private String s3bucket;
    private String seedFilePath;
    private Boolean enableAuthz;
    private Integer opaClientPort;
    private Long policyLoaderIntervalMs;
    private String initialInternalDataSpace;
    private String initialOutboundDataSpace;
    private String initialOwner;
    private Database initialDatabase;
    private HeadersInternalRequestHeaderV2 internalHeader;

    /**
     * Constructor for generating initial settings for application
     *
     * @param config        JsonObject
     * @param vertx         Vertx
     * @param moduleContext Module Context
     * @param contextLogger Context logger to use
     */
    public InitialSettings(JsonObject config, Vertx vertx, ModuleContext moduleContext, ContextLogger contextLogger) {
        moduleConfigMap = Try.ofNullable(config)
                .map(c -> c.getJsonObject("moduleConfigMap"))
                .filter(Objects::nonNull)
                .map(jsonObject -> jsonObject.mapTo(Map.class))
                .orElse(Maps.newHashMap());

        // Get s3bucket from config map
        s3bucket = Try.ofNullable(moduleConfigMap.get("s3bucket"))
                .map(Object::toString).orElse("");
        // Get seedFilePath from config map
        seedFilePath = Try.ofNullable(moduleConfigMap.get("seedFilePath"))
                .map(Object::toString).orElse("");
        // Get initialInternalDataSpace from config map
        initialInternalDataSpace = Try.ofNullable(moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_INTERNAL_DATASPACE_CONFIG_NAME).toString())
                .orElse("");
        // Get initialOutboundDataSpace from config map
        initialOutboundDataSpace = Try.ofNullable(moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_OUTBOUND_DATASPACE_CONFIG_NAME).toString())
                .orElse("");
        // Get initialOwner from config map
        initialOwner = Try.ofNullable(moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_OWNER_CONFIG_NAME).toString())
                .orElse("");

        enableAuthz = Boolean.valueOf(moduleConfigMap
                .getOrDefault("enableAuthz", false).toString());

        policyLoaderIntervalMs = Long.valueOf(moduleConfigMap.getOrDefault("policyLoaderIntervalMs",
                DEFAULT_POLICY_LOADER_INTERVAL_MS).toString());

        opaClientPort = Integer.valueOf(moduleConfigMap
                .getOrDefault("opaClientPort", DEFAULT_OPA_CLIENT_PORT).toString());

        String appName = Try.ofNullable(moduleContext)
                .map(ModuleContext::getAppName)
                .onFailure(ex ->
                        contextLogger.error("Failed to get the application Name: " + ex.getCause().getMessage())
                )
                .orElse("");
        if (!Strings.isNullOrEmpty(appName) && !Strings.isNullOrEmpty(initialInternalDataSpace)) {
            String dbName = String.format("%s-%s-db", appName, initialInternalDataSpace);
            DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                    .setAppName(appName)
                    .setDbName(dbName)
                    .setDataspace(initialInternalDataSpace)
                    .build();
            initialDatabase = WorldviewClientsCache.getInstance()
                    .getWvClient(dbConfig)
                    .map(db -> ((WorldviewDatabaseImpl) db).withContextLogger(contextLogger))
                    .getOrElseGet(error -> {
                        contextLogger.error(format("fail to get wv client for %s", dbName), error);
                        return new WorldviewDatabaseImpl(vertx)
                                .withContextLogger(contextLogger);
                    });
        } else {
            initialDatabase = new WorldviewDatabaseImpl(vertx)
                .withContextLogger(contextLogger);
        }
        internalHeader = buildInitialInternalHeader();
    }

    private HeadersInternalRequestHeaderV2 buildInitialInternalHeader() {

        if (!Strings.isNullOrEmpty(initialOutboundDataSpace) && !Strings.isNullOrEmpty(initialOwner)) {
            HeadersInternalRequestHeaderV2 initialHeader = new HeadersInternalRequestHeaderV2();
            HeaderContextV2 initialHeaderContext = new HeaderContextV2();
            initialHeaderContext.setOwnerId(initialOwner);
            initialHeader.setDataspace(initialOutboundDataSpace);
            initialHeader.setLicensePlate(INITIAL_LICENSE_PLATE);
            initialHeader.setContext(initialHeaderContext);
            return initialHeader;
        } else {
            return null;
        }
    }

    public Map<String, Object> getModuleConfigMap() {
        return moduleConfigMap;
    }

    public String getS3bucket() {
        return s3bucket;
    }

    public String getSeedFilePath() {
        return seedFilePath;
    }

    public Boolean getEnableAuthz() {
        return enableAuthz;
    }

    public Long getPolicyLoaderIntervalMs() {
        return policyLoaderIntervalMs;
    }

    public Integer getOpaClientPort() {
        return opaClientPort;
    }

    public String getInitialInternalDataSpace() {
        return initialInternalDataSpace;
    }

    public String getInitialOutboundDataSpace() {
        return initialOutboundDataSpace;
    }

    public String getInitialOwner() {
        return initialOwner;
    }

    public Database getInitialDatabase() {
        return initialDatabase;
    }

    public InitialSettings setInitialDatabase(Database wvclient) {
        this.initialDatabase = wvclient;
        return this;
    }

    public HeadersInternalRequestHeaderV2 getInternalHeader() {
        return internalHeader;
    }
}
