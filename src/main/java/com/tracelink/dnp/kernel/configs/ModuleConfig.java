package com.tracelink.dnp.kernel.configs;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.Json;

import java.util.List;
import java.util.Map;

@SuppressWarnings("unused")
public class ModuleConfig {

    private String name;

    private String moduleType;

    private String buildName;

    private String provider;

    private String jarfile;

    private String jsFile;

    private String aws;

    private List<ModuleContext.ModuleVerticleConfig> configs;

    private Map<String, Object> configMap;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getModuleType() {
        return moduleType;
    }

    public void setModuleType(String moduleType) {
        this.moduleType = moduleType;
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

    public String getJsFile() {
        return jsFile;
    }

    public void setJsFile(String jsFile) {
        this.jsFile = jsFile;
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

    public Map<String, Object> getConfigMap() {
        return configMap;
    }

    public void setConfigMap(Map<String, Object> configMap) {
        this.configMap = configMap;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }

}
