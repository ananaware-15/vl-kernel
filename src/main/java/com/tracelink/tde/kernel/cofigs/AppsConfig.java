package com.tracelink.tde.kernel.cofigs;

import java.util.List;

public class AppsConfig {

    private List<ApplicationConfig> apps;

    public List<ApplicationConfig> getApps() {
        return apps;
    }

    public void setApps(List<ApplicationConfig> apps) {
        this.apps = apps;
    }

    @Override
    public String toString() {
        return "AppsConfig{"
                + "apps="
                + apps
                + '}';
    }
}
