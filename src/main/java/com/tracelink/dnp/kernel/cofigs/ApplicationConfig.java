package com.tracelink.dnp.kernel.cofigs;

import com.fasterxml.jackson.annotation.JsonProperty;
import io.vertx.core.json.Json;

import java.util.List;

public class ApplicationConfig {

    private String name;

    private String applicationId;

    private List<String> manifestIds;

    private List<String> appversionIds;

    private List<ModuleConfig> modules;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getApplicationId() {
        return applicationId;
    }

    public void setApplicationId(String applicationId) {
        this.applicationId = applicationId;
    }


    public List<ModuleConfig> getModules() {
        return modules;
    }

    public void setModules(List<ModuleConfig> modules) {
        this.modules = modules;
    }

    public List<String> getManifestIds() {
        return manifestIds;
    }

    public void setManifestIds(List<String> manifestIds) {
        this.manifestIds = manifestIds;
    }

    public List<String> getAppversionIds() {
        return appversionIds;
    }

    public void setAppversionIds(List<String> appversionIds) {
        this.appversionIds = appversionIds;
    }

    @Override
    public String toString() {
        return Json.encode(this);
    }
}
