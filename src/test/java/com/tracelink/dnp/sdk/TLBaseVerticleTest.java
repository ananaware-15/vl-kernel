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
import com.tracelink.dnp.sdk.utils.Utils;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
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
@Ignore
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

    private TLBaseVerticle createVerticle() {
        TLBaseVerticle baseVerticle = new TLApplicationVerticle();
        Whitebox.setInternalState(baseVerticle, "vertx", vertx);
        Whitebox.setInternalState(baseVerticle, "baseLogger", baselogger);
        Whitebox.setInternalState(baseVerticle, "moduleContext", moduleContext);
        return baseVerticle;
    }
}
