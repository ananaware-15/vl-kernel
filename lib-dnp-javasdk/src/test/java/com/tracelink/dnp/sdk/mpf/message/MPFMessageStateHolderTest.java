/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message;

import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import org.junit.Test;

import static com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder.MESSAGE_STATE_PREFIX;
import static org.junit.Assert.assertEquals;

public class MPFMessageStateHolderTest {

    @Test
    public void messageStateHolderTests() {
        String messageProcessingId = "msgProcessingId";
        String childMessageProcessingId = "childMessageProcessingId";
        long childMessageProcessingStartedTime = 1764786873041L;

        MPFMessageStateHolder stateHolder = new MPFMessageStateHolder();
        stateHolder.setMessageProcessingIdKey(messageProcessingId);

        stateHolder.setMessageState(MPFMessageState.COMPLETED);
        assertEquals(stateHolder.getMessageStateKeyForRedis(), MESSAGE_STATE_PREFIX + messageProcessingId);
        assertEquals(stateHolder.getMessageStateValueForRedis(), MPFMessageState.COMPLETED.toString());

        stateHolder.setErrorMessageState();
        assertEquals(stateHolder.getMessageStateKeyForRedis(), MESSAGE_STATE_PREFIX + messageProcessingId);
        assertEquals(stateHolder.getMessageStateValueForRedis(), MPFMessageState.ERROR.toString());

        stateHolder.setMessageState(childMessageProcessingId, childMessageProcessingStartedTime);
        assertEquals(stateHolder.getMessageStateKeyForRedis(), MESSAGE_STATE_PREFIX + messageProcessingId);
        assertEquals(stateHolder.getMessageStateValueForRedis(), MPFMessageState.AWAITING_RESPONSE + ":"
                + childMessageProcessingId + ":" + childMessageProcessingStartedTime);
    }
}
