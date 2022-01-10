/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.handlers.messages.v1.common;

import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.messages.TLNotificationMessageReturnSuccess;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpBaseNotificationProcessorV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.DnpMessageProcessorV1Builder;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.nonrx.DnpNotificationProcessorNonRxV1Test;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpNotificationProcessorRxV1;
import com.tracelink.dnp.sdk.handlers.messages.v1.rx.DnpNotificationProcessorRxV1Test;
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
 * The test class for DnpBaseNotificationProcessor
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({System.class, PropertiesUtils.class, DefaultMetricRegistry.class})
public class DnpBaseNotificationProcessorV1Test {

    public Vertx vertx;
    public com.tracelink.dnp.utils.parser.JsonObject moduleConfig;
    public ModuleContext moduleContext;
    public String licensePlate;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", DnpBaseNotificationProcessorV1Test.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", DnpBaseNotificationProcessorV1Test.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        moduleContext = ConfigUtilsForTest.getGeneralModuleContext();
        moduleConfig = new JsonObject(moduleContext.getConfigMap());
        licensePlate = "default";
        MetricTestUtils.setupRegistry();
    }

    @After
    public void clean() {
    }

    static class NotificationTestProcessorV1 extends DnpBaseNotificationProcessorV1 {

        String name;

        protected NotificationTestProcessorV1(DnpMessageProcessorV1Builder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected Try<TLMessageHandler> getAnnotationInformation() {
            return null;
        }

        @Override
        protected Single<TLNotificationMessageReturnSuccess> handleMessage(MPFIntermediateMessageV1 intermediateMessage) {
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
        TLMessageHandlerRegistry registry = new TLMessageHandlerRegistry();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate);
        DnpBaseNotificationProcessorV1 dnpBaseNotificationProcessor1 =
                new NotificationTestProcessorV1(messageProcessorBuilder, "n1");
        DnpBaseNotificationProcessorV1 dnpBaseNotificationProcessor2 =
                new NotificationTestProcessorV1(messageProcessorBuilder, "n2");

        Assert.assertEquals(dnpBaseNotificationProcessor1.getPrefix(), moduleContext.getPrefix());
        dnpBaseNotificationProcessor1.register(tlContext, registry).test();
        dnpBaseNotificationProcessor2.register(tlContext, registry).test();

        Assert.assertEquals(2, registry.getNotificationHandlers().getSize());
        dnpBaseNotificationProcessor1.unregister(tlContext, registry).test();
        Assert.assertEquals(1, registry.getNotificationHandlers().getSize());
    }

    @Test
    public void prefixFQNTest() {
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate);
        DnpBaseNotificationProcessorV1 dnpBaseNotificationProcessor1 =
                new NotificationTestProcessorV1(messageProcessorBuilder, "n1");
        PowerMockito.mockStatic(System.class);
        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("false");
        String prefix = dnpBaseNotificationProcessor1.getPrefix();
        String fqn = dnpBaseNotificationProcessor1.getFQN();
        String name = dnpBaseNotificationProcessor1.getName();

        Assert.assertEquals(prefix, moduleContext.getPrefix());
        Assert.assertEquals(fqn, moduleContext.getPrefix() + name);

        PowerMockito.when(System.getProperty("disableRouting", "false")).thenReturn("true");

        fqn = dnpBaseNotificationProcessor1.getFQN();
        Assert.assertEquals(fqn, name);
    }

    @Test
    public void createDnpNotificationProcessorNonRxTest() {
        DnpNotificationProcessorNonRxV1Test.Notification handler =
                new DnpNotificationProcessorNonRxV1Test.Notification();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withScanRecord(MPFTestBaseHelper.createScanRecord(handler));
        DnpNotificationProcessorNonRxV1 notificationProcessorTest = new DnpNotificationProcessorNonRxV1(
                messageProcessorBuilder);
    }


    @Test
    public void createDnpNotificationProcessorRxTest() {
        DnpNotificationProcessorRxV1Test.Notification handler = new DnpNotificationProcessorRxV1Test.Notification();
        DnpMessageProcessorV1Builder messageProcessorBuilder =
                (DnpMessageProcessorV1Builder) new DnpMessageProcessorV1Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(licensePlate)
                        .withScanRecord(MPFTestBaseHelper.createScanRecord(handler));
        DnpNotificationProcessorRxV1 notificationProcessorTestRx = new DnpNotificationProcessorRxV1(
                messageProcessorBuilder);
    }
}
