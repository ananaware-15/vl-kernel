package com.tracelink.dnp.sdk.healthcheck;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.assertEquals;

public class AliveManagerTest {

    @Test
    public void isAlive() {
        String reasonCode = "CodeZ";

        assertTrue(AliveManager.getInstance().getAliveStatus().getIsAlive());
        AliveManager.getInstance().setAliveStatusFalse(reasonCode);

        assertFalse(AliveManager.getInstance().getAliveStatus().getIsAlive());
        assertEquals(reasonCode, AliveManager.getInstance().getAliveStatus().getReasonCode());
    }
}
