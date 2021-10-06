package com.tracelink.dnp.sdk.health.liveness;

import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertEquals;

public class LivenessManagerTest {

    @Test
    public void isAlive() {
        String reasonCode = "CodeZ";

        assertTrue(LivenessManager.getInstance().getLivenessStatus().getIsAlive());
        LivenessManager.getInstance().setAliveStatusFalse(reasonCode);

        assertFalse(LivenessManager.getInstance().getLivenessStatus().getIsAlive());
        assertEquals(reasonCode, LivenessManager.getInstance().getLivenessStatus().getReasonCode());
    }
}
