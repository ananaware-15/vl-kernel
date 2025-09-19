package com.tracelink.dnp.pojos.kernel;

import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.TldbConfigurationSettingsTypeDefinition;
import io.vertx.core.json.Json;

public class DeploymentConfig {

    private String deploymentName;
    private String deploymentTag;
    private AppsConfig appsConfig;
    private KernelConfigurationSettingsTypeDefinition kernelConfig;
    private TldbConfigurationSettingsTypeDefinition tldbConfig;

    public String getDeploymentName() {
        return deploymentName;
    }

    public void setDeploymentName(String deploymentName) {
        this.deploymentName = deploymentName;
    }

    public DeploymentConfig withDeploymentName(String deploymentName) {
        this.deploymentName = deploymentName;
        return this;
    }

    public String getDeploymentTag() {
        return deploymentTag;
    }

    public void setDeploymentTag(String deploymentTag) {
        this.deploymentTag = deploymentTag;
    }

    public DeploymentConfig withDeploymentTag(String deploymentTag) {
        this.deploymentTag = deploymentTag;
        return this;
    }

    public AppsConfig getAppsConfig() {
        return appsConfig;
    }

    public void setAppsConfig(AppsConfig appsConfig) {
        this.appsConfig = appsConfig;
    }

    public KernelConfigurationSettingsTypeDefinition getKernelConfig() {
        return kernelConfig;
    }

    public void setKernelConfig(KernelConfigurationSettingsTypeDefinition kernelConfig) {
        this.kernelConfig = kernelConfig;
    }

    public TldbConfigurationSettingsTypeDefinition getTldbConfig() {
        return tldbConfig;
    }

    public void setTldbConfig(TldbConfigurationSettingsTypeDefinition tldbConfig) {
        this.tldbConfig = tldbConfig;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }
}
