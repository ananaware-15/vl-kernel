package com.tracelink.dnp.sdk.context;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.common.ModuleInfo;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.models.moduledef.ApplicationStartupPriority;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.vertx.core.json.JsonObject;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class ModuleContext implements ModuleInfo {

    private final String deploymentName;
    private final String provider;
    private final String moduleName;
    private final ModuleType moduleType;
    private final String buildName;
    private final String appName;
    private final String applicationId;
    private final String manifestId;
    private final String projectId;
    private final String jar;
    private final String jsFile;
    private final String deployedAt;
    private final String aws;
    private final ModuleHealthCheckConfig moduleHealthcheck;
    private final List<ModuleVerticleConfig> configs;
    private final Map<String, Object> configMap;
    private final KernelConfigurationSettingsTypeDefinition kernelConfiguration;
    private final ApplicationStartupPriority applicationStartupPriority;

    @JsonIgnore
    private final ClassLoader moduleClassLoader;

    // for access control
    private boolean linking = false;
    private Set<String> linkingOff = new HashSet<>();

    private ModuleContext(ModuleContextBuilder moduleContextBuilder) {
        String appName = StringUtils.defaultString(moduleContextBuilder.appName);
        String applicationId = StringUtils.defaultString(moduleContextBuilder.applicationId);
        String manifestId = StringUtils.defaultString(moduleContextBuilder.manifestId);
        String projectId = StringUtils.defaultString(moduleContextBuilder.projectId);

        Map<String, Object> configMap = Optional.ofNullable(moduleContextBuilder.configMap)
                .map(Maps::newHashMap)
                .orElse(Maps.newHashMap());
        configMap.put("appName", appName);
        configMap.put("applicationId", applicationId);
        configMap.put("manifestId", manifestId);
        configMap.put("projectId", projectId);

        this.deploymentName = moduleContextBuilder.deploymentName;
        this.provider = moduleContextBuilder.provider;
        this.moduleName = moduleContextBuilder.moduleName;
        this.moduleType = ModuleType.fromName(moduleContextBuilder.moduleType);
        this.buildName = moduleContextBuilder.buildName;
        this.appName = appName;
        this.applicationId = applicationId;
        this.manifestId = manifestId;
        this.projectId = projectId;
        this.jar = moduleContextBuilder.jar;
        this.jsFile = moduleContextBuilder.jsFile;
        this.deployedAt = moduleContextBuilder.deployedAt;
        this.aws = moduleContextBuilder.aws;
        this.configs = Optional.ofNullable(moduleContextBuilder.configs).orElse(Lists.newArrayList());
        this.configMap = configMap;

        // Get module healthcheck configuration from module configmap.
        this.moduleHealthcheck = Try.ofNullable(configMap.get("moduleHealthcheck"))
                .flatMap(obj -> Json.convertValue(obj, ModuleHealthCheckConfig.class))
                .getOrElseGet(ex -> new ModuleHealthCheckConfig());

        this.moduleClassLoader = moduleContextBuilder.getModuleClassLoader();
        this.kernelConfiguration = moduleContextBuilder.getKernelConfiguration();
        this.applicationStartupPriority = moduleContextBuilder.getApplicationStartupPriority();
    }

    /**
     * Create an empty builder.
     *
     * @return ModuleContextBuilder
     */
    public static ModuleContextBuilder builder() {
        return new ModuleContextBuilder();
    }

    /**
     * Create a builder preconfigured with the given configuration.
     *
     * @param config - Module configuration
     * @return ModuleContextBuilder
     */
    public static ModuleContextBuilder builder(JsonObject config) {
        return builder()
                .withDeploymentName(config.getString("deploymentName"))
                .withProvider(config.getString("provider"))
                .withModuleName(config.getString("moduleName"))
                .withModuleType(config.getString("moduleType"))
                .withBuildName(config.getString("buildName"))
                .withAppName(config.getString("appName"))
                .withApplicationId(config.getString("applicationId"))
                .withManifestId(config.getString("manifestId"))
                .withProjectId(config.getString("projectId"))
                .withJar(config.getString("jar"))
                .withJsFile(config.getString("jsFile"))
                .withDeployedAt(config.getString("deployedAt"))
                .withAws(config.getString("aws"))
                .withApplicationStartupPriority(config.getString("applicationStartupPriority"))
                .withConfigMap(Try.ofNullable(config.getJsonObject("moduleConfigMap"))
                        .map(JsonObject::encode)
                        .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT))
                        .orElse(Maps.newHashMap()));
    }

    /**
     * Create a builder pre-populated with values from the given module context.
     *
     * @param context - Initial values for builder
     * @return ModuleContextBuilder
     */
    public static ModuleContextBuilder builder(ModuleContext context) {
        return new ModuleContextBuilder()
                .withDeploymentName(context.deploymentName)
                .withProvider(context.provider)
                .withModuleName(context.moduleName)
                .withModuleType(context.moduleType.name())
                .withBuildName(context.buildName)
                .withAppName(context.appName)
                .withApplicationId(context.applicationId)
                .withManifestId(context.manifestId)
                .withProjectId(context.projectId)
                .withJar(context.jar)
                .withJsFile(context.jsFile)
                .withDeployedAt(context.deployedAt)
                .withAws(context.aws)
                .withConfigs(context.configs)
                .withConfigMap(context.configMap)
                .withModuleClassLoader(context.moduleClassLoader)
                .withKernelConfiguration(context.kernelConfiguration)
                .withApplicationStartupPriority(context.applicationStartupPriority.name());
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

    public ModuleType getModuleType() {
        return moduleType;
    }

    public String getBuildName() {
        return buildName;
    }

    public String getApplicationName() {
        return appName;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public String getManifestId() {
        return manifestId;
    }

    public String getProjectId() {
        return projectId;
    }

    public String getJar() {
        return jar;
    }

    public String getJsFile() {
        return jsFile;
    }

    public String getDeployedAt() {
        return deployedAt;
    }

    public String getAws() {
        return aws;
    }

    @Override
    public com.tracelink.dnp.utils.parser.JsonObject getConfig() {
        return com.tracelink.dnp.utils.parser.JsonObject.of(configMap);
    }

    public List<ModuleVerticleConfig> getConfigs() {
        return configs;
    }

    public Map<String, Object> getConfigMap() {
        return configMap;
    }

    /**
     * Set a new configuration.
     *
     * @param configMap - New configuration
     */
    public void setConfigMap(Map<String, Object> configMap) {
        // Overwrite existing keys with new values, and add new keys
        this.configMap.putAll(configMap);

        // Remove keys that no longer exist
        CollectionUtils.removeAll(this.configMap.keySet(), configMap.keySet()).forEach(this.configMap::remove);
    }

    public ModuleHealthCheckConfig getModuleHealthcheck() {
        return moduleHealthcheck;
    }

    public ClassLoader getModuleClassLoader() {
        return moduleClassLoader;
    }

    public KernelConfigurationSettingsTypeDefinition getKernelConfiguration() {
        return kernelConfiguration;
    }

    public ApplicationStartupPriority getApplicationStartupPriority() {
        return applicationStartupPriority;
    }

    public boolean isLinking() {
        return linking;
    }

    public void setLinking(boolean linking) {
        this.linking = linking;
    }

    public Set<String> getLinkingOff() {
        return linkingOff;
    }

    public void setLinkingOff(Set<String> linkingOff) {
        this.linkingOff = linkingOff;
    }

    /**
     * Get the artifact name, regardless of whether it is a Java or JavaScript module.
     *
     * @return Artifact name
     */
    public String getArtifactName() {
        return moduleType == ModuleType.JAVASCRIPT ? getJsFile() : getJar();
    }

    /**
     * Get the prefix for event handlers of the module
     *
     * @return prefix   - prefix
     */
    public String getPrefix() {
        // Note: Event FQN format
        // depId:manifestId:provider:moduleName:moduleBuild:app:
        return String.format("%s:%s:%s:%s:%s:%s:",
                this.deploymentName,
                this.manifestId,
                this.provider,
                this.moduleName,
                this.buildName,
                this.appName);
    }

    /**
     * Get the prefix for message handlers of the module
     *
     * @return prefix   - prefix
     */
    public String getMessageHandlerPrefix() {
        // Note: Message FQN format
        // manifestId:provider:moduleName:moduleBuild:app:
        return String.format("%s:%s:%s:%s:%s:",
                this.manifestId,
                this.provider,
                this.moduleName,
                this.buildName,
                this.appName);
    }

    /**
     * Generate the hash code for parts of the module that don't dynamically change.
     * @return Module hash
     */
    public int moduleHash() {
        return new HashCodeBuilder(17, 37)
                .append(moduleName)
                .append(moduleType)
                .append(appName)
                .append(applicationId)
                .append(manifestId)
                .toHashCode();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (other == null || getClass() != other.getClass()) {
            return false;
        }

        ModuleContext that = (ModuleContext) other;
        return new EqualsBuilder()
                .append(provider, that.provider)
                .append(moduleName, that.moduleName)
                .append(moduleType, that.moduleType)
                .append(buildName, that.buildName)
                .append(appName, that.appName)
                .append(applicationId, that.applicationId)
                .append(manifestId, that.manifestId)
                .append(projectId, that.projectId)
                .append(jar, that.jar)
                .append(jsFile, that.jsFile)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(provider)
                .append(moduleName)
                .append(moduleType)
                .append(buildName)
                .append(appName)
                .append(applicationId)
                .append(manifestId)
                .append(projectId)
                .append(jar)
                .append(jsFile)
                .toHashCode();
    }

    @Override
    public String toString() {
        return "ModuleContext{"
                + "deploymentName='" + deploymentName + '\''
                + ", provider='" + provider + '\''
                + ", moduleName='" + moduleName + '\''
                + ", moduleType=" + moduleType
                + ", buildName='" + buildName + '\''
                + ", appName='" + appName + '\''
                + ", applicationId='" + applicationId + '\''
                + ", manifestId='" + manifestId + '\''
                + ", projectId='" + projectId + '\''
                + ", jar='" + jar + '\''
                + ", jsFile='" + jsFile + '\''
                + ", deployedAt='" + deployedAt + '\''
                + '}';
    }

    public static class ModuleContextBuilder {

        private String deploymentName;
        private String provider;
        private String moduleName;
        private String moduleType;
        private String buildName;
        private String appName;
        private String applicationId;
        private String manifestId;
        private String projectId;
        private String jar;
        private String jsFile;
        private String deployedAt;
        private String aws;
        private List<ModuleVerticleConfig> configs;
        private Map<String, Object> configMap;
        private ClassLoader moduleClassLoader;
        private KernelConfigurationSettingsTypeDefinition kernelConfiguration;
        private ApplicationStartupPriority applicationStartupPriority;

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

        public ModuleContextBuilder withModuleType(String moduleType) {
            this.moduleType = moduleType;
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

        public ModuleContextBuilder withManifestId(String manifestId) {
            this.manifestId = manifestId;
            return this;
        }

        public ModuleContextBuilder withProjectId(String projectId) {
            this.projectId = projectId;
            return this;
        }

        public ModuleContextBuilder withJar(String jar) {
            this.jar = jar;
            return this;
        }

        public ModuleContextBuilder withJsFile(String jsFile) {
            this.jsFile = jsFile;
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

        public ModuleContextBuilder withModuleClassLoader(ClassLoader moduleClassLoader) {
            this.moduleClassLoader = moduleClassLoader;
            return this;
        }

        public ModuleContextBuilder withKernelConfiguration(
                KernelConfigurationSettingsTypeDefinition kernelConfiguration) {
            this.kernelConfiguration = kernelConfiguration;
            return this;
        }

        public ModuleContextBuilder withApplicationStartupPriority(String applicationStartupPriority) {
            this.applicationStartupPriority = ApplicationStartupPriority.fromValue(applicationStartupPriority);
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

        public String getManifestId() {
            return manifestId;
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

        public ClassLoader getModuleClassLoader() {
            return moduleClassLoader;
        }

        public KernelConfigurationSettingsTypeDefinition getKernelConfiguration() {
            return kernelConfiguration;
        }

        public ApplicationStartupPriority getApplicationStartupPriority() {
            return applicationStartupPriority;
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