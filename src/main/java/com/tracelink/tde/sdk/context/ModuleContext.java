package com.tracelink.tde.sdk.context;

public class ModuleContext {

    private String deploymentName;
    private String provider;
    private String moduleName;
    private String buildName;
    private String appName;
    private String jar;
    private String deployedAt;

    private ModuleContext(ModuleContextBuilder moduleContextBuilder) {
        this.deploymentName = moduleContextBuilder.deploymentName;
        this.provider = moduleContextBuilder.provider;
        this.moduleName = moduleContextBuilder.moduleName;
        this.buildName = moduleContextBuilder.buildName;
        this.appName = moduleContextBuilder.appName;
        this.jar = moduleContextBuilder.jar;
        this.deployedAt = moduleContextBuilder.deployedAt;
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
                                    String deployedAt) {
            this.deploymentName = deploymentName;
            this.provider = provider;
            this.moduleName = moduleName;
            this.buildName = buildName;
            this.appName = appName;
            this.jar = jar;
            this.deployedAt = deployedAt;
        }

        public ModuleContext build() {
            return new ModuleContext(this);
        }
    }
}
