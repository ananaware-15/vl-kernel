/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import io.vertx.reactivex.core.Vertx;

/**
 * The test class for TLActivityHandlersRepo
 *
 */
public class TLActivityHandlersRepoTest {

    Vertx vertx;
    TLActivityHandlersRepo activityHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLActivityHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLActivityHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        activityHandlersRepo = TLActivityHandlersRepo.getInstance(vertx);
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpActivityProcessor activityProcessor = Mockito.mock(DnpActivityProcessor.class);
        Mockito.when(activityProcessor.getFQN()).thenReturn("activity-processor");

        DnpActivityProcessorRx activityProcessorRx = Mockito.mock(DnpActivityProcessorRx.class);
        Mockito.when(activityProcessorRx.getFQN()).thenReturn("activity-processor-rx");

        // Add and Get
        activityHandlersRepo.addMessageHandler(activityProcessor);
        activityHandlersRepo.addMessageHandler(activityProcessorRx);

        Assert.assertEquals(activityHandlersRepo.getSize(), 2);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor").get(), activityProcessor);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor-rx").get(), activityProcessorRx);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor").get() instanceof DnpActivityProcessor);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-rx").get() instanceof DnpActivityProcessorRx);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        activityHandlersRepo.removeMessageHandler(activityProcessorRx);
        Assert.assertEquals(activityHandlersRepo.getSize(), 1);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor").get(), activityProcessor);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-rx").isEmpty());
    }

    @Test
    public void singletonTest() {
        TLActivityHandlersRepo activityHandlersRepo2 = TLActivityHandlersRepo.getInstance(vertx);
        Assert.assertEquals(activityHandlersRepo2, activityHandlersRepo);
    }
}
