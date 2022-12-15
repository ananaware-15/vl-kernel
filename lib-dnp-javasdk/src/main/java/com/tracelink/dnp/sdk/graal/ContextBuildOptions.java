package com.tracelink.dnp.sdk.graal;

@SuppressWarnings("unused")
public class ContextBuildOptions {
    private boolean enableHotReload = false;
    private boolean skipFileWrite = false;
    private String additionalModuleLoadDirectory;

    public boolean isEnableHotReload() {
        return enableHotReload;
    }

    public void setEnableHotReload(boolean enableHotReload) {
        this.enableHotReload = enableHotReload;
    }

    public ContextBuildOptions withEnableHotReload(boolean enableHotReload) {
        this.enableHotReload = enableHotReload;
        return this;
    }

    public boolean isSkipFileWrite() {
        return skipFileWrite;
    }

    public void setSkipFileWrite(boolean skipFileWrite) {
        this.skipFileWrite = skipFileWrite;
    }

    public ContextBuildOptions withSkipFileWrite(boolean skipFileWrite) {
        this.skipFileWrite = skipFileWrite;
        return this;
    }

    public String getAdditionalModuleLoadDirectory() {
        return additionalModuleLoadDirectory;
    }

    public void setAdditionalModuleLoadDirectory(String additionalModuleLoadDirectory) {
        this.additionalModuleLoadDirectory = additionalModuleLoadDirectory;
    }

    public ContextBuildOptions withAdditionalModuleLoadDirectory(String additionalModuleLoadDirectory) {
        this.additionalModuleLoadDirectory = additionalModuleLoadDirectory;
        return this;
    }
}
