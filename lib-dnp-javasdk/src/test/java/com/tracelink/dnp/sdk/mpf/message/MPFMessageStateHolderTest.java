/*
 * Copyright (C) 2024. TraceLink Inc.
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
        String parentMessageProcessingId = "parentMessageProcessingId";
        String childMessageProcessingId = "childMessageProcessingId";

        MPFMessageStateHolder completedHolder = new MPFMessageStateHolder(messageProcessingId, MPFMessageState.COMPLETED);
        assertEquals(completedHolder.getMessageStateKeyForRedis(), MESSAGE_STATE_PREFIX + messageProcessingId);
        assertEquals(completedHolder.getMessageStateValueForRedis(), MPFMessageState.COMPLETED.toString());

        completedHolder.setErrorMessageState();
        assertEquals(completedHolder.getMessageStateKeyForRedis(), MESSAGE_STATE_PREFIX + messageProcessingId);
        assertEquals(completedHolder.getMessageStateValueForRedis(), MPFMessageState.ERROR.toString());

        MPFMessageStateHolder awaitingResponseHolder = new MPFMessageStateHolder(parentMessageProcessingId, childMessageProcessingId);
        assertEquals(awaitingResponseHolder.getMessageStateKeyForRedis(), MESSAGE_STATE_PREFIX + parentMessageProcessingId);
        assertEquals(awaitingResponseHolder.getMessageStateValueForRedis(), MPFMessageState.AWAITING_RESPONSE + ":" + childMessageProcessingId);
    }
}
