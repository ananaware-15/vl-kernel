package com.tracelink.dnp.sdk.health.liveness;

public class LivenessManager {

    private static final LivenessManager INSTANCE = new LivenessManager();

    private LivenessStatus livenessStatus;

    private LivenessManager() {
        livenessStatus = new LivenessStatus();
    }

    /**
     * Gets the Liveness Manager instance.
     *
     * @return liveness manager.
     */
    public static LivenessManager getInstance() {
        return INSTANCE;
    }

    /**
     * Sets the liveness status to false with a reason code.
     *
     * @param reasonCode the reason code.
     */
    public void setAliveStatusFalse(String reasonCode) {
        this.livenessStatus.setIsAlive(false);
        this.livenessStatus.setReasonCode(reasonCode);
    }

    /**
     * Gets the liveness status.
     *
     * @return - the liveness status.
     */
    public LivenessStatus getLivenessStatus() {
        return this.livenessStatus;
    }
}
