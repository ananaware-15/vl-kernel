package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.schedulers.Schedulers;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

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
        logger = UnitTestUtils.createUnitTestLogger(getClass());
    }

    @Test
    public void testDnp() {
        String subPackage = "dnp";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = createTLAppScanner(moduleContext, subPackage);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(1));
                    assertThat(results.getProxyHandlers().size(), is(0));
                    assertThat(results.getMessageHandlers().size(), is(3));
                    assertThat(results.getConditionHandlers().size(), is(0));
                    assertThat(results.getTransitionHandlers().size(), is(0));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testDnpRX() {
        String subPackage = "dnprx";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = createTLAppScanner(moduleContext, subPackage);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(1));
                    assertThat(results.getProxyHandlers().size(), is(4));
                    assertThat(results.getMessageHandlers().size(), is(3));
                    assertThat(results.getConditionHandlers().size(), is(1));
                    assertThat(results.getTransitionHandlers().size(), is(1));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testDnpRXScan() {
        // Uses annotation scanning rather than opus-module-def.json
        String subPackage = "dnprx_scan";
        var moduleContext = createModuleContext(subPackage);
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        TLAppScanner scanner = createTLAppScanner(moduleContext, annotationProcessor, subPackage);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(1));
                    assertThat(results.getProxyHandlers().size(), is(4));
                    assertThat(results.getMessageHandlers().size(), is(3));
                    assertThat(results.getConditionHandlers().size(), is(1));
                    assertThat(results.getTransitionHandlers().size(), is(1));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testJs() {
        String subPackage = "js";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = createTLAppScanner(moduleContext, subPackage);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(results.getAppModules().size(), is(1));
                    assertThat(results.getEventHandlers().size(), is(2));
                    assertThat(results.getMessageHandlers().size(), is(1));
                    assertThat(results.getConditionHandlers().size(), is(1));
                    assertThat(results.getTransitionHandlers().size(), is(1));
                    // Should read proxy-events.yml from file in js/module1 directory
                    assertThat(results.getProxyHandlers().size(), is(4));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testJsTranslateAnnotation() {
        String subPackage = "js";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = createTLAppScanner(moduleContext, subPackage);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(((EventScanRecord)results.getEventHandlers().get(0))
                            .getHandlerInfo().isDisableTranslation(), is(true));
                    assertThat(((MessageScanRecord)results.getMessageHandlers().get(0))
                            .getHandlerInfo().isDisableTranslation(), is(true));
                    assertThat(((ProxyEventScanRecord)results.getProxyHandlers().get(3))
                            .getProxyEvent().isDisableTranslation(), is(false));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test
    public void testJsLinkingAnnotation() {
        String subPackage = "js";
        var moduleContext = createModuleContext(subPackage);
        TLAppScanner scanner = createTLAppScanner(moduleContext, subPackage);

        scanner.performScan()
                .doOnSuccess(results -> {
                    assertThat(((EventScanRecord)results.getEventHandlers().get(0))
                            .getHandlerInfo().isDisableLinking(), is(true));
                    assertThat(((MessageScanRecord)results.getMessageHandlers().get(0))
                            .getHandlerInfo().isDisableLinking(), is(true));
                    assertThat(((ProxyEventScanRecord)results.getProxyHandlers().get(3))
                            .getProxyEvent().isDisableLinking(), is(false));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private ModuleContext createModuleContext(String subPackage) {
        String dir;
        ModuleType moduleType;
        if (subPackage.equals("js")) {
            dir = TestUtils.getJarResourceFullPath("js/module1");
            moduleType = ModuleType.JAVASCRIPT;
        } else {
            String baseDir = Path.of("./src/test/java").toAbsolutePath().normalize().toString();
            dir = Path.of(baseDir, getBasePackageName(subPackage).replaceAll("\\.", "/")).toString();
            moduleType = ModuleType.JAVA;
        }

        return ModuleContext.builder().withDeployedAt(dir).withModuleType(moduleType.name()).build();
    }

    private TLAppScanner createTLAppScanner(ModuleContext moduleContext, String subPackage) {
        return createTLAppScanner(moduleContext, null, subPackage);
    }

    private TLAppScanner createTLAppScanner(ModuleContext moduleContext,
                                            AnnotationProcessor annotationProcessor,
                                            String subPackage) {
        return new TLAppScanner(moduleContext, logger, annotationProcessor, getBasePackageName(subPackage));
    }

    private String getBasePackageName(String subPackage) {
        return "com.tracelink.dnp.sdk.appregister.testCases." + subPackage;
    }
}
