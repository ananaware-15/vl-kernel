package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.Test;
import org.mockito.Mockito;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

public class DnpApplicationVerticleDelegateJsTest {

    @Test
    public void registerApplicationModules() {
        Try.run(() -> FieldUtils.writeDeclaredStaticField(
                DnpApplicationVerticleDelegateJs.class,
                "JS_DIRECTORY",
                JsUtils.getJarResourceFullPath("js"),
                true)
        ).onFailure(ex -> fail(ex.getMessage()));
        ModuleContext mc = Mockito.mock(ModuleContext.class);
        Mockito.when(mc.getAppName()).thenReturn("testApp");

        TLApplicationVerticle parentVerticle = new TLApplicationVerticle();
        parentVerticle.init(Vertx.vertx(), Mockito.mock(Context.class));
        parentVerticle.baseLogger = Utils.createStartUpLogger(TLApplicationVerticle.class, mc);
        DnpApplicationVerticleDelegateJs jsVerticleDelegate = new DnpApplicationVerticleDelegateJs(parentVerticle);
        jsVerticleDelegate.registerApplicationModules(mc, Lists.newArrayList()).test();
        assertEquals(2, jsVerticleDelegate.appModuleHolders.size());
    }
}