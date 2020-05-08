/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.Utils;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.powermock.reflect.Whitebox;

import static java.lang.String.format;

/**
 * The test class for TLBaseVerticle
 */
public class TLBaseVerticleTest {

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
        ContextLogger baseLogger = Utils.createStartUpLogger(Vertx.vertx(), "default", "startup", "prometheus", this.getClass(), null);
        Whitebox.setInternalState(TLBaseVerticle.class, "baseLogger", baseLogger);
    }

    @Test
    public void testThreadPoolSettings() {



        TLBaseVerticle baseVerticle = new TLApplicationVerticle();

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
        baseVerticle.setupThreadPools();
        Assert.assertEquals(baseVerticle.threadPool, baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);

        String eventThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"threadPoolSize\": \"10\",\n" +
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

        config = new JsonObject(eventThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        baseVerticle.setupThreadPools();
        Assert.assertEquals(baseVerticle.threadPool, baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);

        String inValidEventThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"threadPoolSize\": \"10\",\n" +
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

        config = new JsonObject(inValidEventThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        baseVerticle.setupThreadPools();
        Assert.assertEquals(baseVerticle.threadPool, baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);

        String messageThreadPoolConfig = "{\n" +
                "  \"deploymentName\": \"dep1\",\n" +
                "  \"provider\": \"tracelink\",\n" +
                "  \"moduleName\": \"module1\",\n" +
                "  \"buildName\":  \"build1\",\n" +
                "  \"appName\": \"app1\",\n" +
                "  \"threadPoolSize\": \"20\",\n" +
                "  \"msgThreadPoolSize\": \"10\",\n" +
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

        config = new JsonObject(messageThreadPoolConfig);
        Whitebox.setInternalState(baseVerticle, "config", config);
        baseVerticle.setupThreadPools();
        Assert.assertTrue(baseVerticle.threadPool != baseVerticle.messageHandlersThreadPool);
        Assert.assertTrue(baseVerticle.threadPool != null);
        Assert.assertTrue(baseVerticle.messageHandlersThreadPool != null);
    }
}
