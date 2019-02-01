package com.tracelink.schema;

import com.tracelink.sdk.TLObject;

public class CreateProjectRequest implements TLObject {

    private String applicationId;
    private String module;
    private String version;

    public String getApplicationId() {
        return applicationId;
    }

    public void setApplicationId(String applicationId) {
        this.applicationId = applicationId;
    }

    public String getModule() {
        return module;
    }

    public void setModule(String module) {
        this.module = module;
    }

    public String getVersion() {
        return version;
    }

    public void setVersion(String version) {
        this.version = version;
    }
}
