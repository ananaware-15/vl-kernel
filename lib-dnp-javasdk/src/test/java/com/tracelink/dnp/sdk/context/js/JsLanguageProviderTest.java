package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.polyglot.Language;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({FeatureToggleClient.class})
@Ignore
public class JsLanguageProviderTest {

    private DnpContextRx context;

    @Before
    public void beforeEach() {
        context = PowerMockito.mock(DnpContextRx.class);
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        PowerMockito.when(context.log()).thenReturn(logger);
    }

    @Test
    public void testUseOld() {
        configureFeatureToggleClient(false);
        assertThat(JsLanguageProvider.getLanguage(context), is(Language.JavaScriptLegacy));
        assertFalse(JsLanguageProvider.isUseNewJavaScript(context));
    }

    @Test
    public void testUseNew() {
        configureFeatureToggleClient(true);
        assertThat(JsLanguageProvider.getLanguage(context), is(Language.JavaScript));
        assertTrue(JsLanguageProvider.isUseNewJavaScript(context));
    }

    @Test
    public void testContextJsUseOld() {
        configureFeatureToggleClient(false);
        DnpContextJs contextJs = PowerMockito.mock(DnpContextJs.class);
        PowerMockito.when(contextJs.contextRx()).thenReturn(context);
        assertThat(JsLanguageProvider.getLanguage(contextJs), is(Language.JavaScriptLegacy));
        assertFalse(JsLanguageProvider.isUseNewJavaScript(contextJs));
    }

    @Test
    public void testContextJsUseNew() {
        configureFeatureToggleClient(true);
        DnpContextJs contextJs = PowerMockito.mock(DnpContextJs.class);
        PowerMockito.when(contextJs.contextRx()).thenReturn(context);
        assertThat(JsLanguageProvider.getLanguage(contextJs), is(Language.JavaScript));
        assertTrue(JsLanguageProvider.isUseNewJavaScript(contextJs));
    }

    private void configureFeatureToggleClient(boolean useNew) {
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(useNew);
    }
}
