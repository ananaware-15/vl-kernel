/*
 *
 *  * Copyright (C) 2024. TraceLink Inc.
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
 * The test class for TLTransactionWorkflowHandlersRepo
 *
 */
public class TLTransactionWorkflowHandlersRepoTest {

    Vertx vertx;
    TLTransactionWorkflowHandlersRepo transactionWorkflowHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLTransactionWorkflowHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLTransactionWorkflowHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        transactionWorkflowHandlersRepo = new TLTransactionWorkflowHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpTransactionWorkflowProcessorRx mfProcessor = Mockito.mock(DnpTransactionWorkflowProcessorRx.class);
        Mockito.when(mfProcessor.getFQN()).thenReturn("mf-processor-rx");

        // Add and Get
        transactionWorkflowHandlersRepo.addTransactionWorkflowHandler(mfProcessor);

        Assert.assertEquals(transactionWorkflowHandlersRepo.getSize(), 1);
        Assert.assertEquals(transactionWorkflowHandlersRepo.getTransactionWorkflowHandler("mf-processor-rx").get(), mfProcessor);
        Assert.assertTrue(transactionWorkflowHandlersRepo.getMessageHandler("mf-processor-rx").get() instanceof DnpTransactionWorkflowProcessorRx);

        // Remove
        transactionWorkflowHandlersRepo.removeTransactionWorkflowHandler(mfProcessor);
        Assert.assertEquals(transactionWorkflowHandlersRepo.getSize(), 0);
        Assert.assertTrue(transactionWorkflowHandlersRepo.getMessageHandler("mf-processor-rx").isEmpty());

        transactionWorkflowHandlersRepo.addMessageHandler(mfProcessor);
        Assert.assertEquals(transactionWorkflowHandlersRepo.getTransactionWorkflowHandler("mf-processor-rx").get(), mfProcessor);
    }
}
