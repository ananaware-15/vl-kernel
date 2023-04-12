/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpNotificationProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpNotificationProcessorRxV2;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import io.vertx.reactivex.core.Vertx;

/**
 * The test class for TLNotificationHandlersRepo
 *
 */
public class TLNotificationHandlersRepoTest {

    Vertx vertx;
    TLNotificationHandlersRepo notificationHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLNotificationHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLNotificationHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        notificationHandlersRepo = new TLNotificationHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpNotificationProcessorJsV2 notificationProcessorJs = Mockito.mock(DnpNotificationProcessorJsV2.class);
        Mockito.when(notificationProcessorJs.getFQN()).thenReturn("notification-processor-js");

        DnpNotificationProcessorRxV2 notificationProcessorRx = Mockito.mock(DnpNotificationProcessorRxV2.class);
        Mockito.when(notificationProcessorRx.getFQN()).thenReturn("notification-processor-rx");

        // Add and Get
        notificationHandlersRepo.addMessageHandler(notificationProcessorJs);
        notificationHandlersRepo.addMessageHandler(notificationProcessorRx);

        Assert.assertEquals(notificationHandlersRepo.getSize(), 2);
        Assert.assertEquals(notificationHandlersRepo.getMessageHandler("notification-processor-js").get(), notificationProcessorJs);
        Assert.assertEquals(notificationHandlersRepo.getMessageHandler("notification-processor-rx").get(), notificationProcessorRx);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notification-processor-js").get() instanceof DnpNotificationProcessorJsV2);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notification-processor-rx").get() instanceof DnpNotificationProcessorRxV2);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        notificationHandlersRepo.removeMessageHandler(notificationProcessorRx);
        Assert.assertEquals(notificationHandlersRepo.getSize(), 1);
        Assert.assertEquals(notificationHandlersRepo.getMessageHandler("notification-processor-js").get(), notificationProcessorJs);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notification-processor-rx").isEmpty());
    }
}
