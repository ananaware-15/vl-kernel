/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.sdk.handlers.messages.v1.common.DnpBaseDeciderProcessorV1Test;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;

import io.reactivex.Single;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tracelink.dnp.sdk.context.MPFTestBaseHelper.createScanRecord;

/**
 * The test class for DnpDeciderProcessorRx
 */
public class DnpDeciderProcessorRxV1Test extends DnpBaseDeciderProcessorV1Test {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-rx-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-rx-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpDeciderProcessorRxV1Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpDeciderProcessorRxV1Test.class));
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
    public static class Decider1Rx extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            return null;
        }
    }

    @Test
    public void createDnpDeciderProcessorTest() {
        Decider1Rx handler = new DnpDeciderProcessorRxV1Test.Decider1Rx();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withScanRecord(createScanRecord(handler))
                        .withLicensePlate(licensePlate);
        DnpDeciderProcessorRxV1 deciderProcessorRx = new DnpDeciderProcessorRxV1(messageProcessorBuilder);

        Assert.assertEquals(deciderProcessorRx.getName(), PROCESSOR_MSG_SERVICE + ":" + PROCESSOR_MSG_TYPE);
    }
}
