/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.s3details.childlist;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildListEntry;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildResponseDetails;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageChildTimeoutDetails;
import com.tracelink.dnp.adminutils.mpf.message.s3details.childlist.MessageErrorDetails;
import com.tracelink.dnp.api.messages.v2.payload.MessageError;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.time.Instant;
import java.util.Collections;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;

/**
 * Test class for the s3details.childlist package
 *
 * Create 13APR2023
 *
 * @author Alex STucki
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class ChildListTest extends MPFTestBaseHelper {


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + ChildListTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + ChildListTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.init();
    }

    @Test
    public void messageChildTimeoutDetailsTest() {
        long time = Instant.now().toEpochMilli();
        String payload1 = "payload1";
        String msgType1 = "msgType1";
        MessageChildTimeoutDetails timeoutDetails = new MessageChildTimeoutDetails()
                .withTimeoutInMilliSecsFromEpoch(time)
                .withTimeOutMessagePayload(payload1)
                .withTimeOutMessageType(msgType1);
        assertEquals(time, timeoutDetails.getTimeoutInMilliSecsFromEpoch());
        assertEquals(payload1, timeoutDetails.getTimeOutMessagePayload());
        assertEquals(msgType1, timeoutDetails.getTimeOutMessageType());

        long time2 = time + 1000;
        String payload2 = "payload2";
        String msgType2 = "msgType2";
        timeoutDetails.setTimeoutInMilliSecsFromEpoch(time2);
        timeoutDetails.setTimeOutMessagePayload(payload2);
        timeoutDetails.setTimeOutMessageType(msgType2);

        assertEquals(time2, timeoutDetails.getTimeoutInMilliSecsFromEpoch());
        assertEquals(payload2, timeoutDetails.getTimeOutMessagePayload());
        assertEquals(msgType2, timeoutDetails.getTimeOutMessageType());
    }

    @Test
    public void messageErrorDetailsTest() {
        String errorCode = "500";
        String errorLocKey = "en";
        String errorMessage = "Error occurred";
        String exceptionClass = "java.io.IOException";
        String argKey = "argKey";
        String argValue = "argValue";
        long time = Instant.now().toEpochMilli();

        MessageErrorDetails messageErrorDetails = new MessageErrorDetails();
        messageErrorDetails.setErrorMessage(errorMessage);
        messageErrorDetails.setTime(time);
        messageErrorDetails.setErrorArgs(Collections.singletonMap(argKey, argValue));
        messageErrorDetails.setErrorCode(errorCode);
        messageErrorDetails.setErrorLocalizationKey(errorLocKey);
        messageErrorDetails.setExceptionClass(exceptionClass);

        assertEquals(errorCode, messageErrorDetails.getErrorCode());
        assertEquals(errorLocKey, messageErrorDetails.getErrorLocalizationKey());
        assertEquals(errorMessage, messageErrorDetails.getErrorMessage());
        assertEquals(exceptionClass, messageErrorDetails.getExceptionClass());
        assertEquals(argValue, messageErrorDetails.getErrorArgs().get(argKey));
        assertEquals(time, messageErrorDetails.getTime());

        MessageError messageError = new MessageError()
                .withErrorCode(errorCode)
                .withErrorMessage(errorMessage)
                .withErrorLocalizationKey(errorLocKey)
                .withExceptionClass(exceptionClass)
                .withErrorArg(argKey, argValue)
                .withIsRetryableError(true);

        messageErrorDetails = new MessageErrorDetails(messageError);

        assertEquals(errorCode, messageErrorDetails.getErrorCode());
        assertEquals(errorLocKey, messageErrorDetails.getErrorLocalizationKey());
        assertEquals(errorMessage, messageErrorDetails.getErrorMessage());
        assertEquals(exceptionClass, messageErrorDetails.getExceptionClass());
        assertEquals(argValue, messageErrorDetails.getErrorArgs().get(argKey));

        messageErrorDetails = new MessageErrorDetails()
                .withErrorMessage(errorMessage)
                .withErrorArgs(Collections.singletonMap(argKey, argValue))
                .withErrorCode(errorCode).withTime(time)
                .withErrorLocalizationKey(errorLocKey)
                .withExceptionClass(exceptionClass);

        assertEquals(errorCode, messageErrorDetails.getErrorCode());
        assertEquals(errorLocKey, messageErrorDetails.getErrorLocalizationKey());
        assertEquals(errorMessage, messageErrorDetails.getErrorMessage());
        assertEquals(exceptionClass, messageErrorDetails.getExceptionClass());
        assertEquals(argValue, messageErrorDetails.getErrorArgs().get(argKey));
        assertEquals(time, messageErrorDetails.getTime());
    }

    @Test
    public void messageChildResponseDetailsTest() {
        long time = Instant.now().toEpochMilli();

        MessageErrorDetails messageErrorDetails = new MessageErrorDetails();

        MessageChildResponseDetails childResponseDetails = new MessageChildResponseDetails();
        childResponseDetails.setErrorDetails(messageErrorDetails);
        childResponseDetails.setSubscribingAppConsumedTime(time);
        childResponseDetails.setSubscribingAppProcessedTime(time);

        assertEquals(messageErrorDetails, childResponseDetails.getErrorDetails());
        assertEquals(time, childResponseDetails.getSubscribingAppConsumedTime());
        assertEquals(time, childResponseDetails.getSubscribingAppProcessedTime());

        childResponseDetails = new MessageChildResponseDetails()
                .withErrorDetails(messageErrorDetails)
                .withSubscribingAppConsumedTime(time)
                .withSubscribingAppProcessedTime(time);

        assertEquals(messageErrorDetails, childResponseDetails.getErrorDetails());
        assertEquals(time, childResponseDetails.getSubscribingAppConsumedTime());
        assertEquals(time, childResponseDetails.getSubscribingAppProcessedTime());

        Message message = MPFBaseUtil.createMockV2Message(null);
        MessageChildResponseDetails convertedDetails = MessageChildResponseDetails.convertToMessageResponseDetail(message);
        assertNotNull(convertedDetails);
    }

    @Test
    public void messageChildListEntryTest() {
        long time = Instant.now().toEpochMilli();
        MessageChildResponseDetails responseDetails = new MessageChildResponseDetails();
        MessageChildTimeoutDetails timeoutDetails = new MessageChildTimeoutDetails();
        MessageChildListEntry entry = new MessageChildListEntry();
        entry.setResponse(responseDetails);
        entry.setTimeoutDetails(timeoutDetails);
        entry.setResponseReceivedTime(time);
        entry.setRequestTimedOutTime(time);

        assertEquals(responseDetails, entry.getResponse());
        assertEquals(timeoutDetails, entry.getTimeoutDetails());
        assertEquals(time, entry.getRequestTimedOutTime());
        assertEquals(time, entry.getResponseReceivedTime());

        entry = new MessageChildListEntry()
                .withResponse(responseDetails)
                .withTimeoutDetails(timeoutDetails)
                .withResponseReceivedTime(time)
                .withRequestTimedOutTime(time);

        assertEquals(responseDetails, entry.getResponse());
        assertEquals(timeoutDetails, entry.getTimeoutDetails());
        assertEquals(time, entry.getRequestTimedOutTime());
        assertEquals(time, entry.getResponseReceivedTime());

        Message message = MPFBaseUtil.createMockV2Message(null);;
        MessageChildListEntry convertedDetails = MessageChildListEntry.convertToChildListEntry(message);
        assertNotNull(convertedDetails);
    }
}

