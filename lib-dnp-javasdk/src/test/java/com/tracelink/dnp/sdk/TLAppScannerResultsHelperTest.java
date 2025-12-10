package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.appregister.TLAppScanner;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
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

import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class TLAppScannerResultsHelperTest {

    @Mock
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());
        setupThreading();
    }

    @Test
    public void testGetSubsetJava() {
        TLAppScanner scanner = new TLAppScanner(createModuleContextJava(), logger, null, "");
        scanner.performScan()
                .doOnSuccess(results -> {
                    TLAppScannerResults dnp = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegate.class);
                    assertThat(dnp.getAppModules().size(), is(0));
                    assertThat(dnp.getEventHandlers().size(), is(1));
                    assertThat(dnp.getProxyHandlers().size(), is(0));
                    assertThat(dnp.getMessageHandlers().size(), is(3));
                    assertThat(dnp.getConditionHandlers().size(), is(0));
                    assertThat(dnp.getTransitionHandlers().size(), is(0));
                    assertThat(dnp.getErrorMessageHandlers().size(), is(0));

                    TLAppScannerResults dnpRx = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegateRx.class);
                    assertThat(dnpRx.getAppModules().size(), is(1));
                    assertThat(dnpRx.getEventHandlers().size(), is(1));
                    assertThat(dnpRx.getProxyHandlers().size(), is(1));
                    assertThat(dnpRx.getMessageHandlers().size(), is(3));
                    assertThat(dnpRx.getConditionHandlers().size(), is(1));
                    assertThat(dnpRx.getTransitionHandlers().size(), is(1));
                    assertThat(dnpRx.getErrorMessageHandlers().size(), is(1));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();

    }

    @Test
    public void testGetSubsetJs() {
        TLAppScanner scanner = new TLAppScanner(createModuleContextJs(), logger, null, "");
        scanner.performScan()
                .doOnSuccess(results -> {
                    TLAppScannerResults js = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegateJs.class);
                    assertThat(js.getAppModules().size(), is(1));
                    assertThat(js.getEventHandlers().size(), is(2));
                    assertThat(js.getProxyHandlers().size(), is(0));
                    assertThat(js.getMessageHandlers().size(), is(1));
                    assertThat(js.getConditionHandlers().size(), is(1));
                    assertThat(js.getConditionHandlers().size(), is(1));
                    assertThat(js.getErrorMessageHandlers().size(), is(1));

                    // Should be only the proxy handlers (they are always RX handlers)
                    TLAppScannerResults dnpRx = TLAppScannerResultsHelper.getSubset(results, DnpApplicationVerticleDelegateRx.class);
                    assertThat(dnpRx.getAppModules().size(), is(0));
                    assertThat(dnpRx.getEventHandlers().size(), is(0));
                    assertThat(dnpRx.getProxyHandlers().size(), is(4));
                    assertThat(dnpRx.getMessageHandlers().size(), is(0));
                    assertThat(dnpRx.getConditionHandlers().size(), is(0));
                    assertThat(dnpRx.getTransitionHandlers().size(), is(0));
                    assertThat(dnpRx.getErrorMessageHandlers().size(), is(0));
                })
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private ModuleContext createModuleContextJava() {
        String javaDir = "src/test/java/com/tracelink/dnp/sdk/appregister/testCases";
        return ModuleContext.builder().withModuleType(ModuleType.JAVA.name()).withDeployedAt(javaDir).build();
    }

    private ModuleContext createModuleContextJs() {
        String jsDir = TestUtils.getJarResourceFullPath("js/module1");
        return ModuleContext.builder().withModuleType(ModuleType.JAVASCRIPT.name()).withDeployedAt(jsDir).build();
    }
}
