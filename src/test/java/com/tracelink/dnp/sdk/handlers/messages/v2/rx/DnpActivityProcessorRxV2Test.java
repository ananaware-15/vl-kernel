/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLActivityMessageReturn;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLActivityMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLActivityReturnV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.common.DnpBaseActivityProcessorV2Test;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.models.HelloRequest;

import io.reactivex.Single;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The class for DnpActivityProcessor
 */
public class DnpActivityProcessorRxV2Test extends DnpBaseActivityProcessorV2Test {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpActivityProcessorRxV2Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpActivityProcessorRxV2Test.class));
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
    public static class ActivityRx2 implements TLActivityMessageHandlerRxV2<HelloRequest> {

        @Override
        public Single<TLActivityReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                         SingleMessage<HelloRequest> payload) {
            return null;
        }
    }

    @Test
    public void createDnpActivityProcessorTest() {
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withMessageHandler(new ActivityRx2())
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate);
        DnpActivityProcessorRxV2 activityProcessorRXTest = new DnpActivityProcessorRxV2(messageProcessorBuilder);

        Assert.assertEquals(activityProcessorRXTest.getName(), PROCESSOR_MSG_SERVICE + ":" + PROCESSOR_MSG_TYPE);
    }
}
