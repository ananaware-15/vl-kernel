/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.sdk.models.HelloRequest;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The test class for DnpNotificationProcessor
 * @author: Andy Nie
 * Created on 2020-05-07
 */
public class DnpNotificationProcessorTest extends DnpBaseNotificationProcessorTest{

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpNotificationProcessorTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpNotificationProcessorTest.class));
        System.out.println("*************************************************************");
    }

    @Override
    public void registerUnregisterTest() {
    }

    @Override
    public void prefixFQNTest() {

    }

    @TLMessageHandler(
            messageType = PROCESSOR_MSG_TYPE,
            messageService = PROCESSOR_MSG_SERVICE
    )
    public static class Notification1 extends TLNotificationMessageHandler<HelloRequest> {

        @Override
        public TLNotificationMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, HelloRequest payload) {
            return null;
        }
    }

    @Test
    public void createDnpNotificationProcessorTest() {
        DnpNotificationProcessor notificationProcessorTest = new DnpNotificationProcessor(vertx, threadPool, moduleConfig,
                moduleContext, new Notification1(), licensePlate);

        Assert.assertEquals(notificationProcessorTest.getName(), PROCESSOR_MSG_SERVICE + ":" +PROCESSOR_MSG_TYPE);
    }
}
