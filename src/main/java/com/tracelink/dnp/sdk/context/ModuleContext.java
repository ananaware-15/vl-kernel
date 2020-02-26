package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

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
    }

    /**
     * Initialize the module context holder
     * @param config - configuration to load into context
     * @return Completable with is done
     */
    public static Completable initialize(JsonObject config) {
        List<String> manifestIds = Try.of(() -> config.getJsonArray("manifestIds"))
                .filter(Objects::nonNull)
                .getOrElseGet(err -> new JsonArray())
                .stream()
                .map(Object::toString)
                .collect(Collectors.toList());

        List<String> appversionIds = Try.of(() -> config.getJsonArray("appversionIds"))
                .filter(Objects::nonNull)
                .getOrElseGet(err -> new JsonArray())
                .stream()
                .map(Object::toString)
                .collect(Collectors.toList());

        return Single.fromCallable(() -> ModuleContext.builder()
                .withDeploymentName(config.getString("deploymentName"))
                .withProvider(config.getString("provider"))
                .withModuleName(config.getString("moduleName"))
                .withBuildName(config.getString("buildName"))
                .withAppName(config.getString("appName"))
                .withApplicationId(config.getString("applicationId"))
                .withManifestIds(manifestIds)
                .withAppversionIds(appversionIds)
                .withJar(config.getString("jar"))
                .withDeployedAt(config.getString("deployedAt"))
                .withAws(config.getString("aws"))
                .build())
                .doOnSuccess(moduleContext -> INSTANCE = moduleContext)
                .ignoreElement();
    }

    /**
     * Get the module context
     * @return Module context
     */
    public static Single<ModuleContext> getModuleContext() {
        if (INSTANCE == null) {
            return Single.error(new IllegalStateException("Module context never initialized"));
        }
        return Single.just(INSTANCE);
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
