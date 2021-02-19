package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.authzclient.TLAuthzClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.backends.BackendRegistries;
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

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class TLAppScannerResultsHelperTest {

    @Mock
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = PowerMockito.mock(ContextLogger.class);
        io.vertx.core.Vertx vertx = io.vertx.core.Vertx.vertx();
        io.vertx.core.Context context = PowerMockito.mock(io.vertx.core.Context.class);

        TLApplicationVerticle vertical = new TLApplicationVerticle();
        vertical.init(vertx, context);
        setupThreading(vertical);
    }

    @Test
    public void testGetSubset() {

        TLAppScanner scanner = new TLAppScanner(Vertx.vertx(),
                createModuleContext(),
                createAnnotationProcessor(),
                getBasePackageName(),
                logger);

        scanner.performScan()
                .doOnSuccess(results -> {
                    // Make sure all classes have been found
                    assertThat(results.getAppModules().size(), is(4));
                    assertThat(results.getEventHandlers().size(), is(6));
                    assertThat(results.getProxyHandlers().size(), is(3));
                    assertThat(results.getMessageHandlers().size(), is(7));
                    assertThat(results.getConditionHandlers().size(), is(2));
                    assertThat(results.getTransitionHandlers().size(), is(2));

                    // Now get each subset
                    TLAppScannerResults legacy = TLAppScannerResultsHelper.getSubset(results, LegacyApplicationVerticleDelegate.class);
                    assertThat(legacy.getAppModules().size(), is(1));
                    assertThat(legacy.getEventHandlers().size(), is(2));
                    assertThat(legacy.getProxyHandlers().size(), is(0));
                    assertThat(legacy.getMessageHandlers().size(), is(0));
                    assertThat(legacy.getConditionHandlers().size(), is(0));
                    assertThat(legacy.getTransitionHandlers().size(), is(0));

                    TLAppScannerResults dnp = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegate.class);
                    assertThat(dnp.getAppModules().size(), is(1));
                    assertThat(dnp.getEventHandlers().size(), is(1));
                    assertThat(dnp.getProxyHandlers().size(), is(0));
                    assertThat(dnp.getMessageHandlers().size(), is(3));
                    assertThat(dnp.getConditionHandlers().size(), is(0));
                    assertThat(dnp.getTransitionHandlers().size(), is(0));

                    TLAppScannerResults dnpRx = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegateRx.class);
                    assertThat(dnpRx.getAppModules().size(), is(1));
                    assertThat(dnpRx.getEventHandlers().size(), is(1));
                    assertThat(dnpRx.getProxyHandlers().size(), is(3));
                    assertThat(dnpRx.getMessageHandlers().size(), is(3));
                    assertThat(dnpRx.getConditionHandlers().size(), is(1));
                    assertThat(dnpRx.getTransitionHandlers().size(), is(1));

                    TLAppScannerResults js = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegateJs.class);
                    assertThat(js.getAppModules().size(), is(1));
                    assertThat(js.getEventHandlers().size(), is(2));
                    assertThat(js.getProxyHandlers().size(), is(0));
                    assertThat(js.getMessageHandlers().size(), is(1));
                    assertThat(js.getConditionHandlers().size(), is(1));
                    assertThat(js.getTransitionHandlers().size(), is(1));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private ModuleContext createModuleContext() {
        String dir = JsUtils.getJarResourceFullPath("js/module1");
        return ModuleContext.builder().withDeployedAt(dir).build();
    }

    private AnnotationProcessor createAnnotationProcessor() {
        return new AnnotationProcessor(this.getClass().getClassLoader(), createModuleContext());
    }

    private String getBasePackageName() {
        return "com.tracelink.dnp.sdk.appregister.testCases";
    }
}
