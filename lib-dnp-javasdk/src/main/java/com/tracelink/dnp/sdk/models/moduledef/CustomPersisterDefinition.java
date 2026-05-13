package com.tracelink.dnp.sdk.models.moduledef;

/**
 * Module definition entry describing a custom persister type and its
 * implementation location.
 */
public class CustomPersisterDefinition {
    private String type;
    private String persister;

    public CustomPersisterDefinition() {
    }

    /**
     * Returns the configured custom persister type.
     *
     * @return the custom persister type
     */
    public String getType() {
        return type;
    }

    /**
     * Sets the configured custom persister type.
     *
     * @param type the custom persister type
     */
    public void setType(String type) {
        this.type = type;
    }

    /**
     * Returns the configured Java class name or JavaScript path.
     *
     * @return the custom persister implementation reference
     */
    public String getPersister() {
        return persister;
    }

    /**
     * Sets the configured Java class name or JavaScript path.
     *
     * @param persister the custom persister implementation reference
     */
    public void setPersister(String persister) {
        this.persister = persister;
    }
}
