package com.tracelink.dnp.sdk.health.liveness;

public class LivenessStatus {
    private String reasonCode;
    private Boolean isAlive;

    public LivenessStatus() {
        this.isAlive = true;
    }

    /**
     * Gets the reason code.
     * @return the reason code.
     */
    public String getReasonCode() {
        return this.reasonCode;
    }

    /**
     * Sets the reason code.
     * @param reasonCode - The reason code.
     */
    public void setReasonCode(String reasonCode) {
        this.reasonCode = reasonCode;
    }

    /**
     * Gets is alive flag.
     * @return the alive flag.
     */
    public Boolean getIsAlive() {
        return this.isAlive;
    }

    /**
     * Sets the is alive flag.
     * @param isAlive - the is alive flag.
     */
    public void setIsAlive(Boolean isAlive) {
        this.isAlive = isAlive;
    }
}
