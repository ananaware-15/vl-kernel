/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessorTest;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessorTest;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpMessageProcessorBuilder;
import com.tracelink.dnp.sdk.models.HelloRequest;
import io.reactivex.Single;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tracelink.dnp.sdk.context.MPFTestBaseHelper.createScanRecord;

/**
 * The test class for DnpDeciderProcessorRx
 *
 */
public class DnpDeciderProcessorRxTest extends DnpBaseDeciderProcessorTest {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-rx-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-rx-service";
    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpDeciderProcessorRxTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpDeciderProcessorRxTest.class));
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
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext, TLObject payload) {
            return null;
        }
    }

    @Test
    public void createDnpDeciderProcessorTest() {
        var handler = new DnpDeciderProcessorRxTest.Decider1Rx();
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withMessageHandler(handler)
                .withScanRecord(createScanRecord(handler))
                .withLicensePlate(licensePlate);
        DnpDeciderProcessorRx deciderProcessorRx = new DnpDeciderProcessorRx(messageProcessorBuilder);

        Assert.assertEquals(deciderProcessorRx.getName(), PROCESSOR_MSG_SERVICE + ":" +PROCESSOR_MSG_TYPE);
    }
}
