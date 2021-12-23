package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class TLAppScannerTest {

    @Mock
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        setupThreading();
        logger = PowerMockito.mock(ContextLogger.class);
    }

    @Test
    public void testLegacy() {
        String subPackage = "legacy";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = new TLAppScanner(Vertx.vertx(),
                moduleContext,
                createAnnotationProcessor(moduleContext),
                getBasePackageName(subPackage),
                logger);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(2));
                    assertThat(results.getMessageHandlers().size(), is(0));
                    assertThat(results.getConditionHandlers().size(), is(0));
                    assertThat(results.getTransitionHandlers().size(), is(0));
                    // Should read proxy-events.yml from resources
                    assertThat(results.getProxyHandlers().size(), is(3));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testDnp() {
        String subPackage = "dnp";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = new TLAppScanner(Vertx.vertx(),
                moduleContext,
                createAnnotationProcessor(moduleContext),
                getBasePackageName(subPackage),
                logger);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(1));
                    assertThat(results.getMessageHandlers().size(), is(3));
                    assertThat(results.getConditionHandlers().size(), is(0));
                    assertThat(results.getTransitionHandlers().size(), is(0));
                    // Should read proxy-events.yml from resources
                    assertThat(results.getProxyHandlers().size(), is(3));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testDnpRX() {
        String subPackage = "dnprx";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = new TLAppScanner(Vertx.vertx(),
                moduleContext,
                createAnnotationProcessor(moduleContext),
                getBasePackageName(subPackage),
                logger);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(1));
                    assertThat(results.getMessageHandlers().size(), is(3));
                    assertThat(results.getConditionHandlers().size(), is(1));
                    assertThat(results.getTransitionHandlers().size(), is(1));
                    // Should read proxy-events.yml from file in dnprx directory
                    assertThat(results.getProxyHandlers().size(), is(4));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testJs() {
        String subPackage = "js";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = new TLAppScanner(Vertx.vertx(),
                moduleContext,
                createAnnotationProcessor(moduleContext),
                getBasePackageName(subPackage),
                logger);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(2));
                    assertThat(results.getMessageHandlers().size(), is(1));
                    assertThat(results.getConditionHandlers().size(), is(1));
                    assertThat(results.getTransitionHandlers().size(), is(1));
                    // Should read proxy-events.yml from file in js/module1 directory
                    assertThat(results.getProxyHandlers().size(), is(5));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testJsTranslateAnnotation() {
        String subPackage = "js";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = new TLAppScanner(Vertx.vertx(),
                moduleContext,
                createAnnotationProcessor(moduleContext),
                getBasePackageName(subPackage),
                logger);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(((JsEventScanRecord)results.getEventHandlers().get(0))
                            .getEventHandlerInfo().isDisableTranslation(), is(true));
                    assertThat(((JsMessageScanRecord)results.getMessageHandlers().get(0))
                            .getMessageHandlerInfo().isDisableTranslation(), is(true));
                    assertThat(((ProxyEventScanRecord)results.getProxyHandlers().get(4))
                            .getProxyEvent().isDisableTranslation(), is(false));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private ModuleContext createModuleContext(String subPackage) {
        String dir;
        if (subPackage.equals("js")) {
            dir = JsUtils.getJarResourceFullPath("js/module1");
        } else {
            String baseDir = Path.of("./src/test/java").toAbsolutePath().normalize().toString();
            dir = Path.of(baseDir, getBasePackageName(subPackage).replaceAll("\\.", "/")).toString();
        }

        return ModuleContext.builder().withDeployedAt(dir).build();
    }

    private AnnotationProcessor createAnnotationProcessor(ModuleContext moduleContext) {
        return new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
    }

    private String getBasePackageName(String subPackage) {
        return "com.tracelink.dnp.sdk.appregister.testCases." + subPackage;
    }
}
