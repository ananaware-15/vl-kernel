package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.DeploymentOptions;

import java.io.File;
import java.nio.file.Path;
import java.util.List;

public class DeploymentData {
    private ModuleContext moduleContext;
    private String artifactName;
    private String artifactLocation;
    private File artifact;
    private Path expandedPath;
    private String templateVerticle;
    private DeploymentOptions deploymentOptions;
    private String isoGroup;
    private List<String> extraClasspath;
    private String deploymentId;
    private String moduleDefJson;
    private TLApplicationVerticle deployedVerticle;
    private boolean deploymentEndInError = false;

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public DeploymentData withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public String getArtifactName() {
        return artifactName;
    }

    public DeploymentData withArtifactName(String artifactName) {
        this.artifactName = artifactName;
        return this;
    }

    public String getArtifactLocation() {
        return artifactLocation;
    }

    public DeploymentData withArtifactLocation(String artifactLocation) {
        this.artifactLocation = artifactLocation;
        return this;
    }

    public File getArtifact() {
        return artifact;
    }

    public DeploymentData withArtifact(File artifact) {
        this.artifact = artifact;
        return this;
    }

    public Path getExpandedPath() {
        return expandedPath;
    }

    public DeploymentData withExpandedPath(Path expandArtifactToTempDirectory) {
        this.expandedPath = expandArtifactToTempDirectory;
        return this;
    }

    public String getTemplateVerticle() {
        return templateVerticle;
    }

    public DeploymentData withTemplateVerticle(String templateVerticle) {
        this.templateVerticle = templateVerticle;
        return this;
    }

    public DeploymentOptions getDeploymentOptions() {
        return deploymentOptions;
    }

    public DeploymentData withDeploymentOptions(DeploymentOptions deploymentOptions) {
        this.deploymentOptions = deploymentOptions;
        return this;
    }

    public String getIsoGroup() {
        return isoGroup;
    }

    public DeploymentData withIsoGroup(String isoGroup) {
        this.isoGroup = isoGroup;
        return this;
    }

    public List<String> getExtraClasspath() {
        return extraClasspath;
    }

    public DeploymentData withExtraClasspath(List<String> extraClasspath) {
        this.extraClasspath = extraClasspath;
        return this;
    }

    public String getDeploymentId() {
        return deploymentId;
    }

    public DeploymentData withDeploymentId(String deploymentId) {
        this.deploymentId = deploymentId;
        return this;
    }

    public String getModuleDefJson() {
        return moduleDefJson;
    }

    public DeploymentData withModuleDefJson(String moduleDefJson) {
        this.moduleDefJson = moduleDefJson;
        return this;
    }

    public TLApplicationVerticle getDeployedVerticle() {
        return this.deployedVerticle;
    }

    public DeploymentData withDeployedVerticle(TLApplicationVerticle verticle) {
        this.deployedVerticle = verticle;
        return this;
    }

    public String javaDeploymentName() {
        return "java:" + templateVerticle;
    }

    public boolean isDeploymentEndInError() {
        return this.deploymentEndInError;
    }

    public DeploymentData withDeploymentEndInError(boolean deploymentEndInError) {
        this.deploymentEndInError = deploymentEndInError;
        return this;
    }
}
