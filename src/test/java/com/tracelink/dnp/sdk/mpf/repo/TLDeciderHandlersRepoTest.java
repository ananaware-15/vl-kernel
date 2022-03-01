/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpDeciderProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpDeciderProcessorRxV1;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import io.vertx.reactivex.core.Vertx;

/**
 * The test class for TLDecidersRepo
 *
 */
public class TLDeciderHandlersRepoTest {

    Vertx vertx;
    TLDeciderHandlersRepo tlDeciderHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLDeciderHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLDeciderHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        tlDeciderHandlersRepo = new TLDeciderHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveGetTest() {
        DnpDeciderProcessorNonRxV1 decider = Mockito.mock(DnpDeciderProcessorNonRxV1.class);
        Mockito.when(decider.getFQN()).thenReturn("decider-processor");

        DnpDeciderProcessorRxV1 deciderRx = Mockito.mock(DnpDeciderProcessorRxV1.class);
        Mockito.when(deciderRx.getFQN()).thenReturn("decider-processor-rx");

        // Add and Get
        tlDeciderHandlersRepo.addMessageHandler(decider);
        tlDeciderHandlersRepo.addMessageHandler(deciderRx);

        Assert.assertEquals(tlDeciderHandlersRepo.getSize(), 2);
        Assert.assertEquals(tlDeciderHandlersRepo.getMessageHandler("decider-processor").get(), decider);
        Assert.assertEquals(tlDeciderHandlersRepo.getMessageHandler("decider-processor-rx").get(), deciderRx);
        Assert.assertTrue(tlDeciderHandlersRepo.getMessageHandler("decider-processor").get() instanceof DnpDeciderProcessorNonRxV1);
        Assert.assertTrue(tlDeciderHandlersRepo.getMessageHandler("decider-processor-rx").get() instanceof DnpDeciderProcessorRxV1);
        Assert.assertTrue(tlDeciderHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        tlDeciderHandlersRepo.removeMessageHandler(deciderRx);
        Assert.assertEquals(tlDeciderHandlersRepo.getSize(), 1);
        Assert.assertEquals(tlDeciderHandlersRepo.getMessageHandler("decider-processor").get(), decider);
        Assert.assertTrue(tlDeciderHandlersRepo.getMessageHandler("decider-processor-rx").isEmpty());
    }
}
