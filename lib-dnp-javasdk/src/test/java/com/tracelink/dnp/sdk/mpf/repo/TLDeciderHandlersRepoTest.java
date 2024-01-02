/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.js.DnpDeciderProcessorJsV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static org.junit.Assert.assertTrue;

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
        DnpDeciderProcessorRxV2 deciderRx = Mockito.mock(DnpDeciderProcessorRxV2.class);
        Mockito.when(deciderRx.getFQN()).thenReturn("decider-processor-rx");

        DnpDeciderProcessorJsV2 deciderJs = Mockito.mock(DnpDeciderProcessorJsV2.class);
        Mockito.when(deciderJs.getFQN()).thenReturn("decider-processor-js");

        // Add and Get
        tlDeciderHandlersRepo.addDeciderHandler(deciderRx);
        tlDeciderHandlersRepo.addDeciderHandler(deciderJs);

        Assert.assertEquals(tlDeciderHandlersRepo.getSize(), 2);
        Assert.assertEquals(tlDeciderHandlersRepo.getMessageHandler("decider-processor-rx").get(), deciderRx);
        Assert.assertEquals(tlDeciderHandlersRepo.getMessageHandler("decider-processor-js").get(), deciderJs);
        assertTrue(tlDeciderHandlersRepo.getMessageHandler("decider-processor-rx").get() instanceof DnpDeciderProcessorRxV2);
        assertTrue(tlDeciderHandlersRepo.getMessageHandler("decider-processor-js").get() instanceof DnpDeciderProcessorJsV2);
        assertTrue(tlDeciderHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        tlDeciderHandlersRepo.removeDeciderHandler(deciderRx);
        Assert.assertEquals(tlDeciderHandlersRepo.getSize(), 1);
        Assert.assertEquals(tlDeciderHandlersRepo.getMessageHandler("decider-processor-js").get(), deciderJs);
        assertTrue(tlDeciderHandlersRepo.getMessageHandler("decider-processor-rx").isEmpty());
    }

    @Test
    public void addDeciderMessageServiceTest() {
        tlDeciderHandlersRepo.addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);
        assertTrue(tlDeciderHandlersRepo.doesMessageServiceExist(DECIDER_MESSAGE_SERVICE));
    }
}
