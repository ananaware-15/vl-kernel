/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.DnpNotificationProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpNotificationProcessorRxTest;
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
        notificationHandlersRepo = TLNotificationHandlersRepo.getInstance(vertx);
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpNotificationProcessor notificationProcessor = Mockito.mock(DnpNotificationProcessor.class);
        Mockito.when(notificationProcessor.getFQN()).thenReturn("notification-processor");

        DnpNotificationProcessorRx notificationProcessorRx = Mockito.mock(DnpNotificationProcessorRx.class);
        Mockito.when(notificationProcessorRx.getFQN()).thenReturn("notification-processor-rx");

        // Add and Get
        notificationHandlersRepo.addMessageHandler(notificationProcessor);
        notificationHandlersRepo.addMessageHandler(notificationProcessorRx);

        Assert.assertEquals(notificationHandlersRepo.getSize(), 2);
        Assert.assertEquals(notificationHandlersRepo.getMessageHandler("notification-processor").get(), notificationProcessor);
        Assert.assertEquals(notificationHandlersRepo.getMessageHandler("notification-processor-rx").get(), notificationProcessorRx);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notification-processor").get() instanceof DnpNotificationProcessor);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notification-processor-rx").get() instanceof DnpNotificationProcessorRx);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        notificationHandlersRepo.removeMessageHandler(notificationProcessorRx);
        Assert.assertEquals(notificationHandlersRepo.getSize(), 1);
        Assert.assertEquals(notificationHandlersRepo.getMessageHandler("notification-processor").get(), notificationProcessor);
        Assert.assertTrue(notificationHandlersRepo.getMessageHandler("notification-processor-rx").isEmpty());
    }

    @Test
    public void singletonTest() {
        TLNotificationHandlersRepo notificationHandlersRepo2 = TLNotificationHandlersRepo.getInstance(vertx);
        Assert.assertEquals(notificationHandlersRepo, notificationHandlersRepo2);
    }
}
