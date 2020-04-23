package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.vertx.core.json.JsonObject;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ModuleContext {

    private static ModuleContext INSTANCE = null;
    private String deploymentName;
    private String provider;
    private String moduleName;
    private String buildName;
    private String appName;
    private String applicationId;
    private List<String> manifestIds;
    private List<String> appversionIds;
    private String jar;
    private String deployedAt;
    private String aws;
    private List<ModuleVerticleConfig> configs;
    private Map<String, Object> configMap;

    private ModuleContext(ModuleContextBuilder moduleContextBuilder) {
        this.deploymentName = moduleContextBuilder.deploymentName;
        this.provider = moduleContextBuilder.provider;
        this.moduleName = moduleContextBuilder.moduleName;
        this.buildName = moduleContextBuilder.buildName;
        this.appName = moduleContextBuilder.appName;
        this.applicationId = moduleContextBuilder.applicationId;
        this.manifestIds = moduleContextBuilder.manifestIds;
        this.appversionIds = moduleContextBuilder.appversionIds;
        this.jar = moduleContextBuilder.jar;
        this.deployedAt = moduleContextBuilder.deployedAt;
        this.aws = moduleContextBuilder.aws;
        this.configs = moduleContextBuilder.configs;
        this.configMap = moduleContextBuilder.configMap;
    }

    /**
     * Initialize the module context holder
     * @param config - configuration to load into context
     */
    public static void initialize(JsonObject config) {
        Try.of(() -> ModuleContext.builder()
                    .withDeploymentName(config.getString("deploymentName"))
                    .withProvider(config.getString("provider"))
                    .withApplicationId(config.getString("applicationId"))
                    .withModuleName(config.getString("moduleName"))
                    .withBuildName(config.getString("buildName"))
                    .withAppName(config.getString("appName"))
                    .withApplicationId(config.getString("applicationId"))
                    .withJar(config.getString("jar"))
                    .withDeployedAt(config.getString("deployedAt"))
                    .withAws(config.getString("aws"))
                    .withConfigMap(Try.ofNullable(config.getJsonObject("moduleConfigMap"))
                            .map(JsonObject::encode)
                            .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                            .peek(map -> map.put("applicationId", Try.ofNullable(config.getString("applicationId"))
                                    .orElse("")))
                            .peek(map -> map.put("appName", Try.ofNullable(config.getString("appName"))
                                    .orElse("")))
                            .orElse(Maps.newHashMap()))
                    .build())
                .onSuccess(moduleContext -> INSTANCE = moduleContext);
    }

    /**
     * Get the module context
     * @return Module context
     */
    public static Try<ModuleContext> getModuleContext() {
        if (INSTANCE == null) {
            return Try.failure(new IllegalStateException("Module context never initialized"));
        }
        return Try.success(INSTANCE);
    }

    public static ModuleContextBuilder builder() {
        return new ModuleContextBuilder();
    }

    public String getDeploymentName() {
        return deploymentName;
    }

    public String getProvider() {
        return provider;
    }

    public String getModuleName() {
        return moduleName;
    }

    public String getBuildName() {
        return buildName;
    }

    public String getAppName() {
        return Optional.ofNullable(appName).orElse("");
    }

    public String getApplicationId() {
        return Optional.ofNullable(applicationId).orElse("");
    }

    public List<String> getManifestIds() {
        return Optional.ofNullable(manifestIds).orElse(new ArrayList<>());
    }

    public List<String> getAppversionIds() {
        return Optional.ofNullable(appversionIds).orElse(new ArrayList<>());
    }

    public String getJar() {
        return jar;
    }

    public String getDeployedAt() {
        return deployedAt;
    }

    public String getAws() {
        return aws;
    }

    public List<ModuleVerticleConfig> getConfigs() {
        return configs;
    }

    public Map<String, Object> getConfigMap() {
        return configMap;
    }

    /**
     * Get the prefix for event handlers of the module
     *
     * @return prefix   - prefix
     */
    public String getPrefix() {

        String prefix = String.format("%s:%s:%s:%s:%s:",
                this.deploymentName,
                this.provider,
                this.moduleName,
                this.buildName,
                this.appName);

        return prefix;
    }

    public static class ModuleContextBuilder {

        private String deploymentName;
        private String provider;
        private String moduleName;
        private String buildName;
        private String appName;
        private String applicationId;
        private List<String> manifestIds;
        private List<String> appversionIds;
        private String jar;
        private String deployedAt;
        private String aws;
        private List<ModuleVerticleConfig> configs;
        private Map<String, Object> configMap;

        public ModuleContextBuilder() {

        }

        public ModuleContextBuilder withDeploymentName(String deploymentName) {
            this.deploymentName = deploymentName;
            return this;
        }

        public ModuleContextBuilder withProvider(String provider) {
            this.provider = provider;
            return this;
        }

        public ModuleContextBuilder withModuleName(String moduleName) {
            this.moduleName = moduleName;
            return this;
        }

        public ModuleContextBuilder withBuildName(String buildName) {
            this.buildName = buildName;
            return this;
        }

        public ModuleContextBuilder withAppName(String appName) {
            this.appName = appName;
            return this;
        }

        public ModuleContextBuilder withApplicationId(String applicationId) {
            this.applicationId = applicationId;
            return this;
        }

        public ModuleContextBuilder withManifestIds(List<String> manifestIds) {
            this.manifestIds = manifestIds;
            return this;
        }

        public ModuleContextBuilder withAppversionIds(List<String> appversionIds) {
            this.appversionIds = appversionIds;
            return this;
        }

        public ModuleContextBuilder withJar(String jar) {
            this.jar = jar;
            return this;
        }

        public ModuleContextBuilder withDeployedAt(String deployedAt) {
            this.deployedAt = deployedAt;
            return this;
        }

        public ModuleContextBuilder withAws(String aws) {
            this.aws = aws;
            return this;
        }

        public ModuleContextBuilder withConfigs(List<ModuleVerticleConfig> configs) {
            this.configs = configs;
            return this;
        }

        public ModuleContextBuilder withConfigMap(Map<String, Object> configMap) {
            this.configMap = configMap;
            return this;
        }

        public ModuleContext build() {
            return new ModuleContext(this);
        }

        public String getDeploymentName() {
            return deploymentName;
        }

        public String getProvider() {
            return provider;
        }

        public String getModuleName() {
            return moduleName;
        }

        public String getBuildName() {
            return buildName;
        }

        public String getAppName() {
            return appName;
        }

        public String getApplicationId() {
            return applicationId;
        }

        public List<String> getManifestIds() {
            return manifestIds;
        }

        public List<String> getAppversionIds() {
            return appversionIds;
        }

        public String getJar() {
            return jar;
        }

        public String getDeployedAt() {
            return deployedAt;
        }

        public String getAws() {
            return aws;
        }

        public List<ModuleVerticleConfig> getConfigs() {
            return configs;
        }

        public Map<String, Object> getConfigMap() {
            return configMap;
        }
    }

    public static class ModuleVerticleConfig {

        private String name;
        private String value;

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getValue() {
            return value;
        }

        public void setValue(String value) {
            this.value = value;
        }

    }
}