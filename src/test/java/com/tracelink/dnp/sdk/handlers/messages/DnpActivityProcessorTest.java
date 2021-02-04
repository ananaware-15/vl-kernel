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
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseActivityProcessorTest;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRxTest;
import com.tracelink.dnp.sdk.models.HelloRequest;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The test class for DnpActivityProcessor
 *
 */
public class DnpActivityProcessorTest extends DnpBaseActivityProcessorTest {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpActivityProcessorTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpActivityProcessorTest.class));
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
    public static class Activity1 extends TLActivityMessageHandler<HelloRequest> {

        @Override
        public TLActivityMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext, HelloRequest payload) {
            return null;
        }
    }

    @Test
    public void createDnpActivityProcessorTest() {
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
            .withVertx(vertx)
            .withThreadPool(threadPool)
            .withModuleConfig(moduleConfig)
            .withModuleContext(moduleContext)
            .withMessageHandler(new Activity1())
            .withLicensePlate(licensePlate);
        DnpActivityProcessor activityProcessor = new DnpActivityProcessor(messageProcessorBuilder);

        Assert.assertEquals(activityProcessor.getName(), PROCESSOR_MSG_SERVICE + ":" + PROCESSOR_MSG_TYPE);
    }
}
