package com.tracelink.dnp.sdk.models.moduledef;

public class CustomPersister {
    private String type;
    private String persister;

    public CustomPersister() {
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public String getPersister() {
        return persister;
    }

    public void setPersister(String persister) {
        this.persister = persister;
    }
}
