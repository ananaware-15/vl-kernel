package com.tracelink.dnp.sdk.health.liveness;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.TitleBanner;

import java.util.Optional;

public class LivenessManager {

    private static final LivenessManager INSTANCE = new LivenessManager();

    private final LivenessStatus livenessStatus;
    private ContextLogger logger;

    private LivenessManager() {
        livenessStatus = new LivenessStatus();
    }

    /**
     * Gets the Liveness Manager instance.
     *
     * @return liveness manager
     */
    public static LivenessManager getInstance() {
        return INSTANCE;
    }

    /**
     * Set the logger for the Liveness Manager.
     *
     * @param logger - Context logger
     */
    public void setLogger(ContextLogger logger) {
        INSTANCE.logger = logger;
    }

    /**
     * Sets the liveness status to false with a reason code.
     *
     * @param reasonCode - The reason code/message
     */
    public void setAliveStatusFalse(String reasonCode) {
        this.livenessStatus.setIsAlive(false);
        this.livenessStatus.setReasonCode(reasonCode);
        Optional.ofNullable(logger)
                .ifPresent(log -> TitleBanner.logAlert(log, "Liveness set to FAILED, reason: " + reasonCode));
    }

    /**
     * Gets the liveness status.
     *
     * @return The liveness status
     */
    public LivenessStatus getLivenessStatus() {
        return this.livenessStatus;
    }
}
