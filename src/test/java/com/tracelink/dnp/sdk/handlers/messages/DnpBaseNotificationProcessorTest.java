/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.handlers.messages;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturn;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessor;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseDeciderProcessorTest;
import com.tracelink.dnp.sdk.handlers.messages.common.DnpBaseNotificationProcessor;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.repo.TLNotificationHandlersRepo;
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

/**
 * The test class for DnpBaseNotificationProcessor
 *
 */
public class DnpBaseNotificationProcessorTest {

    public TLNotificationHandlersRepo notificationHandlersRepo;
    public Vertx vertx;
    public ExecutorService threadPool;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpBaseNotificationProcessorTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpBaseNotificationProcessorTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        notificationHandlersRepo = TLNotificationHandlersRepo.getInstance();
        vertx = Vertx.vertx();
        threadPool = Executors.newFixedThreadPool(1);
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        moduleConfig = new JsonObject(moduleContext.getConfigMap());
        licensePlate = "default";
    }

    @After
    public void clean() {}

    static class NotificationTestProcessor extends DnpBaseNotificationProcessor {

        String name;
        protected NotificationTestProcessor(Vertx vertx, ExecutorService threadPool, JsonObject moduleConfig, ModuleContext moduleContext, String licensePlate, String name) {
            super(vertx, threadPool, moduleConfig, moduleContext, licensePlate);
            this.name = name;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
            return null;
        }

        @Override
        protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage) {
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

        DnpBaseNotificationProcessor dnpBaseNotificationProcessor1 =
                new DnpBaseNotificationProcessorTest.NotificationTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, licensePlate, "n1");
        DnpBaseNotificationProcessor dnpBaseNotificationProcessor2 =
                new DnpBaseNotificationProcessorTest.NotificationTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, licensePlate, "n2");

        Assert.assertEquals(dnpBaseNotificationProcessor1.getPrefix(), moduleContext.getPrefix());
        dnpBaseNotificationProcessor1.register(tlContext).test();
        dnpBaseNotificationProcessor2.register(tlContext).test();

        Assert.assertEquals(2, TLNotificationHandlersRepo.getInstance().getSize());
        dnpBaseNotificationProcessor1.unregister(tlContext).test();
        Assert.assertEquals(1, TLNotificationHandlersRepo.getInstance().getSize());
    }

    @Test
    public void prefixFQNTest() {

        DnpBaseNotificationProcessor dnpBaseNotificationProcessor1 =
                new DnpBaseNotificationProcessorTest.NotificationTestProcessor(vertx, threadPool, moduleConfig,
                        moduleContext, licensePlate, "n1");

        String prefix = dnpBaseNotificationProcessor1.getPrefix();
        String fqn = dnpBaseNotificationProcessor1.getFQN();
        String name = dnpBaseNotificationProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getPrefix());
        Assert.assertEquals(fqn, moduleContext.getPrefix() +  name);

        System.setProperty("disableRouting", "true");

        fqn = dnpBaseNotificationProcessor1.getFQN();
        Assert.assertEquals(fqn, name);

    }
}
