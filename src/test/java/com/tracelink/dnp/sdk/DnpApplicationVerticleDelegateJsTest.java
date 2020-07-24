package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate.ScanResultHelper;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.vertx.core.Context;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpApplicationVerticleDelegateJsTest extends ContextTestHelper {

    private io.vertx.core.Vertx vertx;
    ModuleContext moduleContext;
    DnpApplicationVerticleDelegateJs jsVerticleDelegate;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        Try.run(() -> FieldUtils.writeDeclaredStaticField(
                JsUtils.class,
                "JS_DIRECTORY",
                JsUtils.getJarResourceFullPath("js"),
                true)
        ).onFailure(ex -> fail(ex.getMessage()));
        moduleContext = Mockito.mock(ModuleContext.class);
        Mockito.when(moduleContext.getAppName()).thenReturn("testApp");

        TLApplicationVerticle parentVerticle = new TLApplicationVerticle();
        this.vertx = Vertx.vertx();
        parentVerticle.init(this.vertx, Mockito.mock(Context.class));
        parentVerticle.moduleContext = moduleContext;
        parentVerticle.baseLogger = Utils.createStartUpLogger(TLApplicationVerticle.class, moduleContext);
        parentVerticle.config = new JsonObject().put("threadPoolSize", 1);
        Whitebox.invokeMethod(parentVerticle, "setupThreadPool");

        jsVerticleDelegate = new DnpApplicationVerticleDelegateJs(parentVerticle);
        TLDBClientsRxCache.getInstance().init(new io.vertx.reactivex.core.Vertx(vertx));
    }

    @After
    public void afterEach() {
        vertx.close();
        moduleContext = null;
        jsVerticleDelegate = null;
    }

    @Test
    public void registerApplicationModules() {
        AtomicReference<DnpContextJs> dnpContextJsSpy = new AtomicReference<>();

        ScanResultHelper scannerResultHelper = new ScanResultHelper()
                .withEventHandlersMap(Maps.newHashMap())
                .withModulesMap(Maps.newHashMap())
                .withMessageHandlersMap(Maps.newHashMap());

        jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, scannerResultHelper)
                .andThen(Completable.fromRunnable(() -> {
                    //wrapping the startupContext of the jsVerticleDelegate into a Spy
                    // so that we can spy on the methods being called on it
                    dnpContextJsSpy.set(Mockito.spy((DnpContextJs) jsVerticleDelegate.startupContext));
                    jsVerticleDelegate.startupContext = dnpContextJsSpy.get();
                }))
                .blockingGet();

        // the /src/test/resources/js directory has two modules so here we ensure that that is the case
        assertEquals(2, jsVerticleDelegate.appModuleHolders.size());

        jsVerticleDelegate.onStartup()
                .doOnError(err -> fail(err.getMessage()))
                .blockingGet();
        // the jsVerticleDelegate.onStartup has to call the onStartup of each module.
        // there are two modules registered for this test (module1.js and module2.js).
        // The onStartup method of the module1 invokes the context.transport() where onStartup method of the module2 does not.
        // Both modules use the same startupContext. Therefore the total number of context.transport() calls should be 1
        Mockito.verify(dnpContextJsSpy.get(), Mockito.times(1)).transport();
    }

    @Test
    public void rxUnregisterConsumers() {
        AtomicReference<DnpContextJs> dnpContextJsSpy = new AtomicReference<>();
        ScanResultHelper scannerResultHelper = new ScanResultHelper()
                .withEventHandlersMap(Maps.newHashMap())
                .withModulesMap(Maps.newHashMap())
                .withMessageHandlersMap(Maps.newHashMap());
        jsVerticleDelegate.registerHandlersAndAppModules(moduleContext, scannerResultHelper)
                .andThen(Completable.fromRunnable(() -> {
                    //wrapping the startupContext of the jsVerticleDelegate into a Spy
                    // so that we can spy on the methods being called on it
                    dnpContextJsSpy.set(Mockito.spy((DnpContextJs) jsVerticleDelegate.startupContext));
                    jsVerticleDelegate.startupContext = dnpContextJsSpy.get();
                }))
                .blockingGet();

        // the /src/test/resources/js directory has module1 that has 2 handlers and module2 that has also 2 handlers
        assertEquals(4, jsVerticleDelegate.eventProcessors.size());

        jsVerticleDelegate.rxUnRegisterConsumers()
                .doOnError(err -> fail(err.getMessage()))
                .blockingGet();
        // the jsVerticleDelegate.rxUnRegisterConsumers has to call the preDestroy method of each handler.
        // there are two handlers registered for this test (module1/handlers/handler1.js and module1/handlers/handler2.js).
        // The preDestroy method of handler1 invokes the context.transport() where preDestroy method of the handler2 does not exist.
        // Both handlers use the same startupContext. Therefore the total number of context.transport() calls should be 1
        Mockito.verify(dnpContextJsSpy.get(), Mockito.times(1)).transport();
    }
}