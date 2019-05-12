package com.tracelink.tde.kernel.cofigs;

public class ModuleConfig {

    private String name;

    private String buildName;

    private String provider;

    private String jarfile;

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

    @Override
    public String toString() {
        return "ModuleConfig{"
                + "name='" + name + '\''
                + ", buildName='" + buildName
                + '\''
                + ", provider='" + provider + '\''
                + ", jarfile='" + jarfile + '\''
                + '}';
    }
}
