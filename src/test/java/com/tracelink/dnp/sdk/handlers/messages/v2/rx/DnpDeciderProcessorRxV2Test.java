/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v2.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.common.DnpBaseDeciderProcessorV2Test;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;

import io.reactivex.Single;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The test class for DnpDeciderProcessorRx
 */
public class DnpDeciderProcessorRxV2Test extends DnpBaseDeciderProcessorV2Test {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-rx-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-rx-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpDeciderProcessorRxV2Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpDeciderProcessorRxV2Test.class));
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
    public static class DeciderRx2 implements TLDeciderMessageHandlerRxV2<SingleMessage<TLObject>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage<TLObject> payload) {
            return null;
        }
    }

    @Test
    public void createDnpDeciderProcessorTest() {
        DnpMessageProcessorV2Builder messageProcessorBuilder = (DnpMessageProcessorV2Builder)
                new DnpMessageProcessorV2Builder()
                        .withMessageHandler(new DeciderRx2())
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate);
        DnpDeciderProcessorRxV2 deciderProcessorRx = new DnpDeciderProcessorRxV2(messageProcessorBuilder);

        Assert.assertEquals(deciderProcessorRx.getName(), PROCESSOR_MSG_SERVICE + ":" + PROCESSOR_MSG_TYPE);
    }
}
