/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages.common;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.DnpDeciderProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.repo.TLDecidersRepo;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.junit.Assume.assumeTrue;

/**
 * The test class for DnpBaseDeciderProcessor
 *
 * @author: Andy Nie
 */
public class DnpBaseDeciderProcessorTest {

    public TLDecidersRepo decidersRepo;
    public Vertx vertx;
    public ExecutorService threadPool;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpBaseDeciderProcessorTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpBaseDeciderProcessorTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        decidersRepo = TLDecidersRepo.getInstance();
        vertx = Vertx.vertx();
        threadPool = Executors.newFixedThreadPool(1);
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        moduleConfig = new JsonObject(moduleContext.getConfigMap());
        licensePlate = "default";
    }

    @After
    public void clean() {}

    static class DeciderTestProcessor extends DnpBaseDeciderProcessor {

        String name;
        protected DeciderTestProcessor(Vertx vertx, ExecutorService threadPool, JsonObject moduleConfig, ModuleContext moduleContext, String licensePlate, String name) {
            super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
            this.name = name;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
            return null;
        }

        @Override
        protected Single<TLDeciderMessageReturn> handleMessage(MPFIntermidateMessage intermidateMessage) {
            return null;
        }

        @Override
        public String getName() {
            return name;
        }
    }

    @Test
    public void registerUnregisterTest() {

        TLContext tlContext = Mockito.mock(TLContext.class);

        DnpBaseDeciderProcessor dnpBaseDeciderProcessor1 =
                new DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, licensePlate, "d1");
        DnpBaseDeciderProcessor dnpBaseDeciderProcessor2 =
                new DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, licensePlate, "d2");

        Assert.assertEquals(dnpBaseDeciderProcessor1.getPrefix(), moduleContext.getPrefix());
        dnpBaseDeciderProcessor1.register(tlContext).test();
        dnpBaseDeciderProcessor2.register(tlContext).test();

        Assert.assertEquals(2, TLDecidersRepo.getInstance().getSize());
        dnpBaseDeciderProcessor1.unregister(tlContext).test();
        Assert.assertEquals(1, TLDecidersRepo.getInstance().getSize());
    }

    @Test
    public void prefixFQNTest() {

        DnpBaseDeciderProcessor dnpBaseDeciderProcessor1 =
                new DeciderTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, licensePlate, "d1");

        String prefix = dnpBaseDeciderProcessor1.getPrefix();
        String fqn = dnpBaseDeciderProcessor1.getFQN();
        String name = dnpBaseDeciderProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getPrefix());
        Assert.assertEquals(fqn, moduleContext.getPrefix() +  name);

        System.setProperty("disableRouting", "true");

        fqn = dnpBaseDeciderProcessor1.getFQN();
        Assert.assertEquals(fqn, name);

    }
}
