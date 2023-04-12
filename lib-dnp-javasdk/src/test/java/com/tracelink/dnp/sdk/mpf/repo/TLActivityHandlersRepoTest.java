/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpActivityProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpActivityProcessorRxV2;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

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
        activityHandlersRepo = new TLActivityHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpActivityProcessorJsV2 activityProcessor = Mockito.mock(DnpActivityProcessorJsV2.class);
        Mockito.when(activityProcessor.getFQN()).thenReturn("activity-processor-js");

        DnpActivityProcessorRxV2 activityProcessorRx = Mockito.mock(DnpActivityProcessorRxV2.class);
        Mockito.when(activityProcessorRx.getFQN()).thenReturn("activity-processor-rx");

        // Add and Get
        activityHandlersRepo.addMessageHandler(activityProcessor);
        activityHandlersRepo.addMessageHandler(activityProcessorRx);

        Assert.assertEquals(activityHandlersRepo.getSize(), 2);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor-js").get(), activityProcessor);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor-rx").get(), activityProcessorRx);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-js").get() instanceof DnpActivityProcessorJsV2);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-rx").get() instanceof DnpActivityProcessorRxV2);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        activityHandlersRepo.removeMessageHandler(activityProcessorRx);
        Assert.assertEquals(activityHandlersRepo.getSize(), 1);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor-js").get(), activityProcessor);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-rx").isEmpty());
    }
}
