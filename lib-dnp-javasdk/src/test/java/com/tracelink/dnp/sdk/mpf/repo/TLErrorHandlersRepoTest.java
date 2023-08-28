/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderErrorMessageProcessorRxV2;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The test class for TLErrorHandlersRepo
 *
 */
public class TLErrorHandlersRepoTest {

    Vertx vertx;
    TLErrorHandlersRepo errorHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLErrorHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLErrorHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        errorHandlersRepo = new TLErrorHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void addRemoveAndGetTest() {
        DnpDeciderErrorMessageProcessorRxV2 errorProcessor = Mockito.mock(DnpDeciderErrorMessageProcessorRxV2.class);
        Mockito.when(errorProcessor.getFQN()).thenReturn("error-processor-rx");

        // Add and Get
        errorHandlersRepo.addErrorHandler(errorProcessor);

        Assert.assertEquals(errorHandlersRepo.getSize(), 1);
        Assert.assertEquals(errorHandlersRepo.getErrorHandler("error-processor-rx").get(), errorProcessor);
        Assert.assertTrue(errorHandlersRepo.getMessageHandler("error-processor-rx").get() instanceof DnpDeciderErrorMessageProcessorRxV2);

        // Remove
        errorHandlersRepo.removeErrorHandler(errorProcessor);
        Assert.assertEquals(errorHandlersRepo.getSize(), 0);
        Assert.assertTrue(errorHandlersRepo.getMessageHandler("error-processor-rx").isEmpty());

        errorHandlersRepo.addMessageHandler(errorProcessor);
        Assert.assertEquals(errorHandlersRepo.getErrorHandler("error-processor-rx").get(), errorProcessor);
    }
}
