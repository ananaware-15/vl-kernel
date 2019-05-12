package com.tracelink.tde.kernel.cofigs;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

public class ApplicationConfig {

    private String name;

    private List<ModuleConfig> modules;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public List<ModuleConfig> getModules() {
        return modules;
    }

    public void setModules(List<ModuleConfig> modules) {
        this.modules = modules;
    }

    @Override
    public String toString() {
        return "ApplicationConfig{"
                + "name='" + name + '\''
                + ", modules=" + modules
                + '}';
    }
}
