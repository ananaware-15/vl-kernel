/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.common;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.TLActivityMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseActivityProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpActivityProcessorNonRxV1Test;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpActivityProcessorRxV1Test;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFIntermediateMessageV1;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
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

/**
 * The test class for DnpBaseActivityProcessor
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class})
public class DnpBaseActivityProcessorV1Test {

    public TLMessageHandlerRegistry handlerRegistry;
    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpBaseActivityProcessorV1Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpBaseActivityProcessorV1Test.class));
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
    public void clean() {
    }

    static class ActivityTestProcessorV1 extends DnpBaseActivityProcessorV1 {

        String name;

        protected ActivityTestProcessorV1(DnpMessageProcessorV1Builder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected Single<TLActivityMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1 intermediateMessage) {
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

        @Override
        public DnpContextBuilder.BuilderType getBuilderType() {
            return DnpContextBuilder.BuilderType.NON_RX;
        }
    }

    @Test
    public void registerUnregisterTest() {

        TLContext tlContext = Mockito.mock(TLContext.class);
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate);
        DnpBaseActivityProcessorV1 dnpBaseActivityProcessor1 =
                new ActivityTestProcessorV1(messageProcessorBuilder, "a1");
        DnpBaseActivityProcessorV1 dnpBaseActivityProcessor2 =
                new ActivityTestProcessorV1(messageProcessorBuilder, "a2");

        Assert.assertEquals(dnpBaseActivityProcessor1.getPrefix(), moduleContext.getPrefix());
        dnpBaseActivityProcessor1.register(tlContext, handlerRegistry).test();
        dnpBaseActivityProcessor2.register(tlContext, handlerRegistry).test();

        Assert.assertEquals(2, handlerRegistry.getActivityHandlers().getSize());
        dnpBaseActivityProcessor1.unregister(tlContext, handlerRegistry).test();
        Assert.assertEquals(1, handlerRegistry.getActivityHandlers().getSize());
    }

    @Test
    public void prefixFQNTest() {

        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate);
        DnpBaseActivityProcessorV1 dnpBaseActivityProcessor1 =
                new ActivityTestProcessorV1(messageProcessorBuilder, "a1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        new ActivityTestProcessorV1(messageProcessorBuilder, "a1");

        String prefix = dnpBaseActivityProcessor1.getPrefix();
        String fqn = dnpBaseActivityProcessor1.getFQN();
        String name = dnpBaseActivityProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getPrefix());
        Assert.assertEquals(fqn, moduleContext.getPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseActivityProcessor1.getFQN();
        Assert.assertEquals(fqn, name);
    }

    @Test
    public void createDnpActivityProcessorNonRxTest() {
        DnpActivityProcessorNonRxV1Test.Activity handler = new DnpActivityProcessorNonRxV1Test.Activity();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withScanRecord(MPFTestBaseHelper.createScanRecord(handler));
        DnpActivityProcessorNonRxV1 activityProcessor = new DnpActivityProcessorNonRxV1(messageProcessorBuilder);
    }


    @Test
    public void createDnpActivityProcessorRxTest() {
        DnpActivityProcessorRxV1Test.Activity handler = new DnpActivityProcessorRxV1Test.Activity();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withScanRecord(MPFTestBaseHelper.createScanRecord(handler));
        DnpActivityProcessorRxV1 activityProcessorRXTest = new DnpActivityProcessorRxV1(messageProcessorBuilder);
    }
}
