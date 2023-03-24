package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.polyglot.Language;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({FeatureToggleClient.class})
public class JsLanguageProviderTest {

    @Test
    public void testUseOld() {
        configureFeatureToggleClient(false);
        DnpContextRx context = PowerMockito.mock(DnpContextRx.class);
        assertThat(JsLanguageProvider.getLanguage(context), is(Language.JavaScriptLegacy));
    }

    @Test
    public void testUseNew() {
        configureFeatureToggleClient(true);
        DnpContextRx context = PowerMockito.mock(DnpContextRx.class);
        assertThat(JsLanguageProvider.getLanguage(context), is(Language.JavaScript));
    }

    @Test
    public void testContextJs() {
        configureFeatureToggleClient(true);
        DnpContextRx context = PowerMockito.mock(DnpContextRx.class);
        DnpContextJs contextJs = PowerMockito.mock(DnpContextJs.class);
        PowerMockito.when(contextJs.contextRx()).thenReturn(context);
        assertThat(JsLanguageProvider.getLanguage(contextJs), is(Language.JavaScript));
    }

    private void configureFeatureToggleClient(boolean useNew) {
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(useNew);
    }
}
