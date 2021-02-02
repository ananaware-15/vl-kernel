/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.LOGGER_OWNER_ID;
import static java.lang.String.format;

/**
 * The test class for TLBaseVerticle
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({EnvironmentUtils.class})
public class TLBaseVerticleTest {

    Vertx vertx;
    ContextLogger baselogger;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", TLBaseVerticleTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }
    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(format("**** End Test %s", TLBaseVerticleTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        baselogger = Utils.createLogger(GlobalConstants.STARTUP_EVENTNAME, GlobalConstants.STARTUP_DATASPACE, LOGGER_OWNER_ID, this.getClass(), null);
    }

    @Test
    public void testThreadPoolSettings() throws Exception{

        TLBaseVerticle baseVerticle = new TLApplicationVerticle();
        Whitebox.setInternalState(baseVerticle, "vertx", vertx);
        Whitebox.setInternalState(baseVerticle, "baseLogger", baselogger);

        String noThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"moduleConfigMap\": {\n" +
                "    \"s3bucket\": \"default-s3bucket\",\n" +
                "    \"initialOutboundDataSpace\":\"default\",\n" +
                "    \"initialInternalDataSpace\": \"default\",\n" +
                "    \"initialOwner\": \"00000000-0000-0000-0000-00000000000\",\n" +
                "    \"deploymentId\": \"dep1\",\n" +
                "    \"moduleName\": \"module1\",\n" +
                "    \"provider\": \"tracelink\",\n" +
                "    \"buildName\":  \"build-number-1\",\n" +
                "    \"applicationName\": \"app1\"\n" +
                "  }\n" +
                "}";

        JsonObject config = new JsonObject(noThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        Whitebox.invokeMethod(baseVerticle, "setupThreadPool");
        Assert.assertEquals(baseVerticle.threadPool, baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);
    }

    @Test
    public void messageThreadPoolTest2() throws Exception{
        TLBaseVerticle baseVerticle = new TLApplicationVerticle();
        Whitebox.setInternalState(baseVerticle, "vertx", vertx);
        Whitebox.setInternalState(baseVerticle, "baseLogger", baselogger);

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getThreadPoolSize()).thenReturn(10);

        String eventThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"moduleConfigMap\": {\n" +
                "    \"s3bucket\": \"default-s3bucket\",\n" +
                "    \"initialOutboundDataSpace\":\"default\",\n" +
                "    \"initialInternalDataSpace\": \"default\",\n" +
                "    \"initialOwner\": \"00000000-0000-0000-0000-00000000000\",\n" +
                "    \"deploymentId\": \"dep1\",\n" +
                "    \"moduleName\": \"module1\",\n" +
                "    \"provider\": \"tracelink\",\n" +
                "    \"buildName\":  \"build-number-1\",\n" +
                "    \"applicationName\": \"app1\"\n" +
                "  }\n" +
                "}";

        JsonObject config = new JsonObject(eventThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        Whitebox.invokeMethod(baseVerticle, "setupThreadPool");
        Assert.assertEquals(baseVerticle.threadPool, baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);
    }

    @Test
    public void messageThreadPoolTest3() throws Exception{
        TLBaseVerticle baseVerticle = new TLApplicationVerticle();
        Whitebox.setInternalState(baseVerticle, "vertx", vertx);
        Whitebox.setInternalState(baseVerticle, "baseLogger", baselogger);

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getThreadPoolSize()).thenReturn(10);

        String inValidEventThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"moduleConfigMap\": {\n" +
                "    \"s3bucket\": \"default-s3bucket\",\n" +
                "    \"initialOutboundDataSpace\":\"default\",\n" +
                "    \"initialInternalDataSpace\": \"default\",\n" +
                "    \"initialOwner\": \"00000000-0000-0000-0000-00000000000\",\n" +
                "    \"deploymentId\": \"dep1\",\n" +
                "    \"moduleName\": \"module1\",\n" +
                "    \"provider\": \"tracelink\",\n" +
                "    \"buildName\":  \"build-number-1\",\n" +
                "    \"applicationName\": \"app1\"\n" +
                "  }\n" +
                "}";

        JsonObject config = new JsonObject(inValidEventThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        Whitebox.invokeMethod(baseVerticle, "setupThreadPool");
        Assert.assertEquals(baseVerticle.threadPool, baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);
    }

    @Test
    public void messageThreadPoolTest4() throws Exception{
        TLBaseVerticle baseVerticle = new TLApplicationVerticle();
        Whitebox.setInternalState(baseVerticle, "vertx", vertx);
        Whitebox.setInternalState(baseVerticle, "baseLogger", baselogger);

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getThreadPoolSize()).thenReturn(20);

        String messageThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"moduleConfigMap\": {\n" +
                "    \"s3bucket\": \"default-s3bucket\",\n" +
                "    \"initialOutboundDataSpace\":\"default\",\n" +
                "    \"initialInternalDataSpace\": \"default\",\n" +
                "    \"initialOwner\": \"00000000-0000-0000-0000-00000000000\",\n" +
                "    \"deploymentId\": \"dep1\",\n" +
                "    \"moduleName\": \"module1\",\n" +
                "    \"provider\": \"tracelink\",\n" +
                "    \"buildName\":  \"build-number-1\",\n" +
                "    \"applicationName\": \"app1\",\n" +
                "    \"msgThreadPoolSize\": \"10\"\n" +
                "  }\n" +
                "}";

        JsonObject config = new JsonObject(messageThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        Whitebox.invokeMethod(baseVerticle, "setupThreadPool");
        Assert.assertTrue(baseVerticle.threadPool != baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);
        Assert.assertTrue(baseVerticle.messageHandlersThreadPool != null);
    }
}
