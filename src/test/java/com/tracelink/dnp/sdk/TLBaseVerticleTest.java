/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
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

/**
 * The test class for TLBaseVerticle
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({EnvironmentUtils.class})
public class TLBaseVerticleTest {

    Vertx vertx;
    ContextLogger baselogger;
    ModuleContext moduleContext;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLBaseVerticleTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLBaseVerticleTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void init() {
        vertx = Vertx.vertx();
        baselogger = Utils.createLogger("default", "startup", "promethus", this.getClass(), null);
        moduleContext = ModuleContext.builder().withModuleName("TLBaseVerticleTest").withBuildName("1").build();
    }

    @Test
    public void testThreadPoolSettings() throws Exception{
        TLBaseVerticle baseVerticle = createVerticle();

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
                "    \"initialOwner\": \"prometheus\",\n" +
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
        Assert.assertEquals(TLThreadHelper.getThreadPoolExecutorService(), baseVerticle.messageHandlersThreadPool);
        Assert.assertNotNull(TLThreadHelper.getThreadPoolExecutorService());
    }

    @Test
    public void messageThreadPoolTest2() throws Exception{
        TLBaseVerticle baseVerticle = createVerticle();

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
                "    \"initialOwner\": \"prometheus\",\n" +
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
        Assert.assertEquals(TLThreadHelper.getThreadPoolExecutorService(), baseVerticle.messageHandlersThreadPool);
        Assert.assertNotNull(TLThreadHelper.getThreadPoolExecutorService());
    }

    @Test
    public void messageThreadPoolTest3() throws Exception{
        TLBaseVerticle baseVerticle = createVerticle();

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
                "    \"initialOwner\": \"prometheus\",\n" +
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
        Assert.assertEquals(TLThreadHelper.getThreadPoolExecutorService(), baseVerticle.messageHandlersThreadPool);
        Assert.assertNotNull(TLThreadHelper.getThreadPoolExecutorService());
    }

    @Test
    public void messageThreadPoolTest4() throws Exception{
        TLBaseVerticle baseVerticle = createVerticle();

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
                "    \"initialOwner\": \"prometheus\",\n" +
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
        Assert.assertNotSame(TLThreadHelper.getThreadPoolExecutorService(), baseVerticle.messageHandlersThreadPool);
        Assert.assertNotNull(TLThreadHelper.getThreadPoolExecutorService());
        Assert.assertNotNull(baseVerticle.messageHandlersThreadPool);
    }

    private TLBaseVerticle createVerticle() {
        TLBaseVerticle baseVerticle = new TLApplicationVerticle();
        Whitebox.setInternalState(baseVerticle, "vertx", vertx);
        Whitebox.setInternalState(baseVerticle, "baseLogger", baselogger);
        Whitebox.setInternalState(baseVerticle, "moduleContext", moduleContext);
        return baseVerticle;
    }
}
