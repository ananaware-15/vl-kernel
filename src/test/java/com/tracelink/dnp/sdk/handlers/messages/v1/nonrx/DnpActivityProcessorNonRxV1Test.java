/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.nonrx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.sdk.handlers.messages.v1.common.DnpBaseActivityProcessorV1Test;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.models.HelloRequest;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tracelink.dnp.sdk.context.MPFTestBaseHelper.createScanRecord;

/**
 * The test class for DnpActivityProcessor
 */
public class DnpActivityProcessorNonRxV1Test extends DnpBaseActivityProcessorV1Test {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpActivityProcessorNonRxV1Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpActivityProcessorNonRxV1Test.class));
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
        public TLActivityMessageReturn processMessage(DnpContext dnpContext, MPFContext mpfContext,
                                                      HelloRequest payload) {
            return null;
        }
    }

    @Test
    public void createDnpActivityProcessorTest() {
        Activity1 handler = new Activity1();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withScanRecord(createScanRecord(handler));
        DnpActivityProcessorNonRxV1 activityProcessor = new DnpActivityProcessorNonRxV1(messageProcessorBuilder);

        Assert.assertEquals(activityProcessor.getName(), PROCESSOR_MSG_SERVICE + ":" + PROCESSOR_MSG_TYPE);
    }
}
