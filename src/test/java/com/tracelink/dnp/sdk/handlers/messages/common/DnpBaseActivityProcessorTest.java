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
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.message.MPFIntermidateMessage;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.ConfigUtilsForTest;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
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
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

/**
 * The test class for DnpBaseActivityProcessor
 *
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class,RedisClientHolder.class})
public class DnpBaseActivityProcessorTest {

    public TLMessageHandlerRegistry handlerRegistry;
    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpBaseActivityProcessorTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpBaseActivityProcessorTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        handlerRegistry = new TLMessageHandlerRegistry();
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        moduleConfig = new JsonObject(moduleContext.getConfigMap());
        licensePlate = "default";
        MetricTestUtils.setupRegistry();
    }

    @After
    public void clean() {}

    static class ActivityTestProcessor extends DnpBaseActivityProcessor {

        String name;
        protected ActivityTestProcessor(DnpMessageProcessorBuilder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermidateMessage intermidateMessage) {
            return null;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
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
        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withLicensePlate(licensePlate);
        DnpBaseActivityProcessor dnpBaseActivityProcessor1 =
                new DnpBaseActivityProcessorTest.ActivityTestProcessor(messageProcessorBuilder, "a1");
        DnpBaseActivityProcessor dnpBaseActivityProcessor2 =
                new DnpBaseActivityProcessorTest.ActivityTestProcessor(messageProcessorBuilder, "a2");

        Assert.assertEquals(dnpBaseActivityProcessor1.getPrefix(), moduleContext.getPrefix());
        dnpBaseActivityProcessor1.register(tlContext, handlerRegistry).test();
        dnpBaseActivityProcessor2.register(tlContext, handlerRegistry).test();

        Assert.assertEquals(2, handlerRegistry.getActivityHandlers().getSize());
        dnpBaseActivityProcessor1.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(1, handlerRegistry.getActivityHandlers().getSize());
    }

    @Test
    public void prefixFQNTest() {

        DnpMessageProcessorBuilder messageProcessorBuilder = new DnpMessageProcessorBuilder()
            .withVertx(vertx)
            .withModuleConfig(moduleConfig)
            .withModuleContext(moduleContext)
            .withLicensePlate(licensePlate);
        DnpBaseActivityProcessor dnpBaseActivityProcessor1 =
                new DnpBaseActivityProcessorTest.ActivityTestProcessor(messageProcessorBuilder, "a1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
                new DnpBaseActivityProcessorTest.ActivityTestProcessor(messageProcessorBuilder, "a1");

        String prefix = dnpBaseActivityProcessor1.getPrefix();
        String fqn = dnpBaseActivityProcessor1.getFQN();
        String name = dnpBaseActivityProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getPrefix());
        Assert.assertEquals(fqn, moduleContext.getPrefix() +  name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseActivityProcessor1.getFQN();
        Assert.assertEquals(fqn, name);
    }
}
