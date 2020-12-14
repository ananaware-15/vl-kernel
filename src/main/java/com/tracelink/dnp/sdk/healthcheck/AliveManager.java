package com.tracelink.dnp.sdk.healthcheck;

public class AliveManager {

    private static AliveManager INSTANCE;

    private AliveStatus aliveStatus;

    private AliveManager() {
        aliveStatus = new AliveStatus();
    }

    /**
     * Gets the Alive Manager instance.
     * @return alive manager.
     */
    public static AliveManager getInstance() {
        if (INSTANCE == null) {
            INSTANCE = new AliveManager();
        }

        return INSTANCE;
    }

    /**
     * Sets the alive status to false with a reason code.
     * @param reasonCode the reason code.
     */
    public void setAliveStatusFalse(String reasonCode) {
        this.aliveStatus.setIsAlive(false);
        this.aliveStatus.setReasonCode(reasonCode);
    }

    /**
     * Gets the alive status.
     * @return - the alive status.
     */
    public AliveStatus getAliveStatus() {
        return this.aliveStatus;
    }
}
