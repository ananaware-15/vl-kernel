/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpTransactionWorkflowProcessorRx;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The test class for TLMessageFlowHandlersRepo
 *
 */
public class TLMessageFlowHandlersRepoTest {

    Vertx vertx;
    TLMessageFlowHandlersRepo messageFlowHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLMessageFlowHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLMessageFlowHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        messageFlowHandlersRepo = new TLMessageFlowHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpTransactionWorkflowProcessorRx mfProcessor = Mockito.mock(DnpTransactionWorkflowProcessorRx.class);
        Mockito.when(mfProcessor.getFQN()).thenReturn("mf-processor-rx");

        // Add and Get
        messageFlowHandlersRepo.addMessageFlowHandler(mfProcessor);

        Assert.assertEquals(messageFlowHandlersRepo.getSize(), 1);
        Assert.assertEquals(messageFlowHandlersRepo.getMessageFlowHandler("mf-processor-rx").get(), mfProcessor);
        Assert.assertTrue(messageFlowHandlersRepo.getMessageHandler("mf-processor-rx").get() instanceof DnpTransactionWorkflowProcessorRx);

        // Remove
        messageFlowHandlersRepo.removeMessageFlowHandler(mfProcessor);
        Assert.assertEquals(messageFlowHandlersRepo.getSize(), 0);
        Assert.assertTrue(messageFlowHandlersRepo.getMessageHandler("mf-processor-rx").isEmpty());

        messageFlowHandlersRepo.addMessageHandler(mfProcessor);
        Assert.assertEquals(messageFlowHandlersRepo.getMessageFlowHandler("mf-processor-rx").get(), mfProcessor);
    }
}
