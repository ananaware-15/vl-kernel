/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.rx;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.sdk.handlers.messages.v1.common.DnpBaseNotificationProcessorV1Test;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.models.HelloRequest;

import io.reactivex.Single;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import static com.tracelink.dnp.sdk.context.MPFTestBaseHelper.createScanRecord;

/**
 * The test class for DnpNotificationProcessor
 */
public class DnpNotificationProcessorRxV1Test extends DnpBaseNotificationProcessorV1Test {

    private static final String PROCESSOR_MSG_TYPE = "app1:processor-type:v1";
    private static final String PROCESSOR_MSG_SERVICE = "app1:processor-service";

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpNotificationProcessorRxV1Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpNotificationProcessorRxV1Test.class));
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
    public static class NotificationRx1 extends TLNotificationMessageHandlerRx<HelloRequest> {

        @Override
        public Single<TLNotificationMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                                  HelloRequest payload) {
            return null;
        }
    }

    @Test
    public void createDnpNotificationRxProcessorTest() {
        var handler = new NotificationRx1();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(new NotificationRx1())
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withScanRecord(createScanRecord(handler))
                        .withLicensePlate(licensePlate);
        DnpNotificationProcessorRxV1 notificationProcessorTestRx = new DnpNotificationProcessorRxV1(
                messageProcessorBuilder);

        Assert.assertEquals(notificationProcessorTestRx.getName(), PROCESSOR_MSG_SERVICE + ":" + PROCESSOR_MSG_TYPE);
    }
}
