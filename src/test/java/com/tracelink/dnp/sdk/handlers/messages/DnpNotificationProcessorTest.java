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
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessorTest;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.models.HelloRequest;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The test class for DnpNotificationProcessor
 *
 */
public class DnpNotificationProcessorTest extends DnpBaseNotificationProcessorTest {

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
        DnpMessageProcessorV1Builder messageProcessorBuilder = new DnpMessageProcessorV1Builder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withMessageHandler(new Notification1())
                .withLicensePlate(licensePlate);
        DnpNotificationProcessorNonRxV1 notificationProcessorTest = new DnpNotificationProcessorNonRxV1(messageProcessorBuilder);

        Assert.assertEquals(notificationProcessorTest.getName(), PROCESSOR_MSG_SERVICE + ":" +PROCESSOR_MSG_TYPE);
    }
}
