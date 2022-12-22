/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1;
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
        activityHandlersRepo = new TLActivityHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpActivityProcessorNonRxV1 activityProcessor = Mockito.mock(DnpActivityProcessorNonRxV1.class);
        Mockito.when(activityProcessor.getFQN()).thenReturn("activity-processor");

        DnpActivityProcessorRxV1 activityProcessorRx = Mockito.mock(DnpActivityProcessorRxV1.class);
        Mockito.when(activityProcessorRx.getFQN()).thenReturn("activity-processor-rx");

        // Add and Get
        activityHandlersRepo.addMessageHandler(activityProcessor);
        activityHandlersRepo.addMessageHandler(activityProcessorRx);

        Assert.assertEquals(activityHandlersRepo.getSize(), 2);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor").get(), activityProcessor);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor-rx").get(), activityProcessorRx);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor").get() instanceof DnpActivityProcessorNonRxV1);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-rx").get() instanceof DnpActivityProcessorRxV1);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        activityHandlersRepo.removeMessageHandler(activityProcessorRx);
        Assert.assertEquals(activityHandlersRepo.getSize(), 1);
        Assert.assertEquals(activityHandlersRepo.getMessageHandler("activity-processor").get(), activityProcessor);
        Assert.assertTrue(activityHandlersRepo.getMessageHandler("activity-processor-rx").isEmpty());
    }
}
