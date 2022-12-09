package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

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
    private final Map<String, Object> moduleConfigMap;
    private final String s3bucket;
    private final String seedFilePath;
    private final Boolean enableAuthz;
    private final Integer opaClientPort;
    private final Long policyLoaderIntervalMs;
    private final Boolean enableS3BackwardCompatibility;
    private final String initialInternalDataSpace;
    private final String initialOutboundDataSpace;
    private final String initialOwner;
    private final HeadersInternalRequestHeaderV2 internalHeader;

    /**
     * Constructor for generating initial settings for application
     *
     * @param moduleConfigMap ConfigMap Converted to a Map
     * @param moduleContext   Module Context
     */
    public InitialSettings(Map<String, Object> moduleConfigMap, ModuleContext moduleContext) {
        this.moduleConfigMap = moduleConfigMap;
        // Get s3bucket from config map
        s3bucket = Try.ofNullable(this.moduleConfigMap.get("s3bucket"))
                .map(Object::toString).orElse("");
        // Get seedFilePath from config map
        seedFilePath = Try.ofNullable(this.moduleConfigMap.get("seedFilePath"))
                .map(Object::toString).orElse("");
        // Get initialInternalDataSpace from config map
        initialInternalDataSpace = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_INTERNAL_DATASPACE_CONFIG_NAME).toString())
                .orElse("");
        // Get initialOutboundDataSpace from config map
        initialOutboundDataSpace = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_OUTBOUND_DATASPACE_CONFIG_NAME).toString())
                .orElse("");
        // Get initialOwner from config map
        initialOwner = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_OWNER_CONFIG_NAME).toString())
                .orElse("");

        enableAuthz = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> Boolean.valueOf(moduleConfig.getOrDefault("enableAuthz",false)
                        .toString())).orElse(false);

        policyLoaderIntervalMs = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> Long.valueOf(moduleConfig.getOrDefault("policyLoaderIntervalMs",
                        DEFAULT_POLICY_LOADER_INTERVAL_MS)
                        .toString())).orElse(60000L);

        enableS3BackwardCompatibility = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> Boolean.valueOf(moduleConfig.getOrDefault("enableS3BackwardCompatibility",
                        true)
                        .toString())).orElse(true);

        opaClientPort = Try.ofNullable(this.moduleConfigMap)
                .map(moduleConfig -> Integer.valueOf(moduleConfig.getOrDefault("opaClientPort",
                        DEFAULT_OPA_CLIENT_PORT).toString())).orElse(8181);

        String appName = Try.ofNullable(moduleContext)
                .map(ModuleContext::getAppName)
                .orElse("");
        internalHeader = buildInitialInternalHeader(appName);
    }

    private HeadersInternalRequestHeaderV2 buildInitialInternalHeader(String appName) {

        if (StringUtils.isNoneEmpty(initialOutboundDataSpace, initialOwner)) {
            HeaderContextV2 initialHeaderContext = new HeaderContextV2()
                    .withOwnerId(initialOwner)
                    .withAppName(appName);

            return new HeadersInternalRequestHeaderV2()
                    .withDataspace(initialOutboundDataSpace)
                    .withLicensePlate(INITIAL_LICENSE_PLATE)
                    .withContextualOwner(initialOwner)
                    .withContext(initialHeaderContext);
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

    public HeadersInternalRequestHeaderV2 getInternalHeader() {
        return internalHeader;
    }

    public Boolean getEnableS3BackwardCompatibility() {
        return enableS3BackwardCompatibility;
    }
}
