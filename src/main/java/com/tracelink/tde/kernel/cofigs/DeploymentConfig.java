package com.tracelink.tde.kernel.cofigs;

public class DeploymentConfig {

    private String deploymentName;

    private String deploymentTag;

    private AppsConfig appsConfig;

    public String getDeploymentName() {
        return deploymentName;
    }

    public void setDeploymentName(String deploymentName) {
        this.deploymentName = deploymentName;
    }

    public String getDeploymentTag() {
        return deploymentTag;
    }

    public void setDeploymentTag(String deploymentTag) {
        this.deploymentTag = deploymentTag;
    }

    public AppsConfig getAppsConfig() {
        return appsConfig;
    }

    public void setAppsConfig(AppsConfig appsConfig) {
        this.appsConfig = appsConfig;
    }

    @Override
    public String toString() {
        return "DeploymentConfig{"
                + "deploymentName='"
                + deploymentName + '\''
                + ", deploymentTag='"
                + deploymentTag
                + '\''
                + ", appsConfig="
                + appsConfig + '}';
    }
}
