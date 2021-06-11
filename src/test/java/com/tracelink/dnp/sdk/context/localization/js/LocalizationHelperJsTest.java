package com.tracelink.dnp.sdk.context.localization.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class LocalizationHelperJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/localization/localizationHelperTest.js";
    private static final String appName = "localization";
    private static final String moduleName = "module-localization";

    private JsTestEntity jsEntity;

    public LocalizationHelperJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
    }

    @Test
    public void localizeEnTest() {
        setup("en_us");
        jsEntity.asyncExecute(createEvent())
                .doOnSuccess(resp -> {
                    // Should be value of "i18n.browse.action.edit.i18n" from en.json
                    assertThat(resp, is("Edit"));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void localizeDeTest() {
        setup("de");
        jsEntity.asyncExecute(createEvent())
                .doOnSuccess(resp -> {
                    // Should be value of "i18n.browse.action.edit.i18n" from de.json
                    assertThat(resp, is("Bearbeiten"));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void localizeDefaultTest() {
        setup("fr");
        jsEntity.asyncExecute(createEvent())
                .doOnSuccess(resp -> {
                    // Since "fr" language not set, but default is set,
                    // should be value of "i18n.browse.action.edit.i18n" from en.json
                    assertThat(resp, is("Edit"));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void localizeNoDefaultTest() {
        setup("fr");
        jsEntity.asyncExecute(createEvent(false))
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(BadRequestException.class)));
                    assertThat(ex.getMessage(), is("Language 'fr' not configured and no default set"));
                })
                .test()
                .assertError(BadRequestException.class);
    }

    @Test
    public void loadFileNotFoundTest() {
        setup("es");
        jsEntity.asyncExecute(createEvent())
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(BadRequestException.class)));
                    assertThat(ex.getMessage(), containsString("File not found"));
                })
                .test()
                .assertError(BadRequestException.class);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), containsString("File not found"));
    }

    @Test
    public void loadFileInvalidTest() {
        setup("it");
        jsEntity.asyncExecute(createEvent())
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(BadRequestException.class)));
                    assertThat(ex.getMessage(), containsString("Unable to load"));
                })
                .test()
                .assertError(BadRequestException.class);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).info(msgCaptor.capture());
        assertThat(msgCaptor.getValue(), containsString("Unable to load"));
    }

    @Override
    protected ModuleContext buildModuleContext() {
        return ModuleContext.builder()
                .withApplicationId(uuid())
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/context/localization"))
                .withDeploymentName("testDep")
                .withProvider(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withModuleName(moduleName)
                .withBuildName("testBuild")
                .withAppName(appName)
                .build();
    }

    private void setup(String lang) {
        JsonObject defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        HeadersInternalRequestHeaderV2 header = createRequestHeader().withLocalizationCode(lang);
        moduleContext = buildModuleContext();

        dnpContext = (DnpContextRx) DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(defaultConfig)
                .withHeader(header)
                .withLogger(contextLogger)
                .withModuleContext(moduleContext)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withVertx(vertx)
                .withJsContextPoolSupplier(ContextPoolHelper::getGraalContextPoolForHandler)
                .withPolicyVerifier(PowerMockito.mock(PolicyVerifier.class))
                .withPrefixLookupManager(PowerMockito.mock(PrefixLookupManagerVertex.class))
                .withVaultKeyLoader(PowerMockito.mock(VaultKeyLoader.class))
                .buildRx()
                .blockingGet();
        dnpContextJs = new DnpContextJs(dnpContext, moduleContext);
        jsEntity = createEntity();
    }

    private String createEvent() {
        return createEvent(true);
    }

    private String createEvent(boolean includeDefault) {
        Map<String, Object> event = Map.of("includeDefault", includeDefault);
        return Json.encode(event).orElse("");
    }
}
