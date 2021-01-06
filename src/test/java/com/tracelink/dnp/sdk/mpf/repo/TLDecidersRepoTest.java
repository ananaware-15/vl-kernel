/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.DnpActivityProcessor;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpActivityProcessorRx;
import com.tracelink.dnp.sdk.handlers.messages.rx.DnpDeciderProcessorRx;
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
public class TLDecidersRepoTest {

    Vertx vertx;
    TLDecidersRepo tlDecidersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLDecidersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLDecidersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        tlDecidersRepo = TLDecidersRepo.getInstance(vertx);
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveGetTest() {
        DnpDeciderProcessor decider = Mockito.mock(DnpDeciderProcessor.class);
        Mockito.when(decider.getFQN()).thenReturn("decider-processor");

        DnpDeciderProcessorRx deciderRx = Mockito.mock(DnpDeciderProcessorRx.class);
        Mockito.when(deciderRx.getFQN()).thenReturn("decider-processor-rx");

        // Add and Get
        tlDecidersRepo.addMessageHandler(decider);
        tlDecidersRepo.addMessageHandler(deciderRx);

        Assert.assertEquals(tlDecidersRepo.getSize(), 2);
        Assert.assertEquals(tlDecidersRepo.getMessageHandler("decider-processor").get(), decider);
        Assert.assertEquals(tlDecidersRepo.getMessageHandler("decider-processor-rx").get(), deciderRx);
        Assert.assertTrue(tlDecidersRepo.getMessageHandler("decider-processor").get() instanceof DnpDeciderProcessor);
        Assert.assertTrue(tlDecidersRepo.getMessageHandler("decider-processor-rx").get() instanceof DnpDeciderProcessorRx);
        Assert.assertTrue(tlDecidersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        tlDecidersRepo.removeMessageHandler(deciderRx);
        Assert.assertEquals(tlDecidersRepo.getSize(), 1);
        Assert.assertEquals(tlDecidersRepo.getMessageHandler("decider-processor").get(), decider);
        Assert.assertTrue(tlDecidersRepo.getMessageHandler("decider-processor-rx").isEmpty());
    }

    @Test
    public void singletonTest() {
        TLDecidersRepo tlDecidersRepo2 = TLDecidersRepo.getInstance(vertx);
        Assert.assertEquals(tlDecidersRepo2, tlDecidersRepo);
    }
}
