package com.tracelink.tde.sdk.context;

import java.util.List;

public class ModuleContext {

    private String deploymentName;
    private String provider;
    private String moduleName;
    private String buildName;
    private String appName;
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
        this.jar = moduleContextBuilder.jar;
        this.deployedAt = moduleContextBuilder.deployedAt;
        this.aws = moduleContextBuilder.aws;
        this.configs = moduleContextBuilder.configs;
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

        /**
         * Constructor for the ModuleContextBuilder
         *
         * @param deploymentName    - deployment name
         * @param provider          - provider of the module
         * @param moduleName        - module name
         * @param buildName         - build name
         * @param appName           - application name
         * @param jar               - the name of the jar
         * @param deployedAt        - deployedAt
         */
        public ModuleContextBuilder(String deploymentName,
                                    String provider,
                                    String moduleName,
                                    String buildName,
                                    String appName,
                                    String jar,
                                    String aws,
                                    String deployedAt) {
            this.deploymentName = deploymentName;
            this.provider = provider;
            this.moduleName = moduleName;
            this.buildName = buildName;
            this.appName = appName;
            this.jar = jar;
            this.aws = aws;
            this.deployedAt = deployedAt;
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
