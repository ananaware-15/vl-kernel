package com.tracelink.dnp.kernel.cofigs;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.Json;

import java.util.List;

public class ModuleConfig {

    private String name;

    private String buildName;

    private String provider;

    private String jarfile;

    private String aws;

    private List<ModuleContext.ModuleVerticleConfig> configs;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getBuildName() {
        return buildName;
    }

    public void setBuildName(String buildName) {
        this.buildName = buildName;
    }

    public String getProvider() {
        return provider;
    }

    public void setProvider(String provider) {
        this.provider = provider;
    }

    public String getJarfile() {
        return jarfile;
    }

    public void setJarfile(String jarfile) {
        this.jarfile = jarfile;
    }

    public String getAws() {
        return aws;
    }

    public void setAws(String aws) {
        this.aws = aws;
    }

    public List<ModuleContext.ModuleVerticleConfig> getConfigs() {
        return configs;
    }

    public void setConfigs(List<ModuleContext.ModuleVerticleConfig> configs) {
        this.configs = configs;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }

}
