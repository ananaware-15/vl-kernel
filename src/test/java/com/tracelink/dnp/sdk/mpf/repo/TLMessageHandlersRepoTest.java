/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.mpf.repo;

import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

/**
 * The test class for TLMessageHandlersRepo
 * @author: Andy Nie
 * Created on 2020-05-07
 */
public class TLMessageHandlersRepoTest {

    TLMessageHandlersRepo messageHandlersRepo;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", TLMessageHandlersRepoTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", TLMessageHandlersRepoTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        messageHandlersRepo = new TLMessageHandlersRepo();
    }

    @After
    public void clean() {}

    @Test
    public void testAddRemoveAndGet() {
        TLMessageProcessor messageProcessor = Mockito.mock(TLMessageProcessor.class);
        Mockito.when(messageProcessor.getFQN()).thenReturn("p1");

        TLMessageProcessor messageProcessor2 = Mockito.mock(TLMessageProcessor.class);
        Mockito.when(messageProcessor2.getFQN()).thenReturn("p2");

        // Add and Get
        messageHandlersRepo.addMessageHandler(messageProcessor);
        messageHandlersRepo.addMessageHandler(messageProcessor2);

        Assert.assertEquals(messageHandlersRepo.getSize(), 2);
        Assert.assertEquals(messageHandlersRepo.getMessageHandler("p1").get(), messageProcessor);
        Assert.assertEquals(messageHandlersRepo.getMessageHandler("p2").get(), messageProcessor2);
        Assert.assertTrue(messageHandlersRepo.getMessageHandler("notExist").isEmpty());

        // Remove
        messageHandlersRepo.removeMessageHandler(messageProcessor2);
        Assert.assertEquals(messageHandlersRepo.getSize(), 1);
        Assert.assertEquals(messageHandlersRepo.getMessageHandler("p1").get(), messageProcessor);
        Assert.assertTrue(messageHandlersRepo.getMessageHandler("p2").isEmpty());
    }

}
