package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class JsDefinitionReaderTest {

    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());
    }

    @Test
    public void testModuleInfo() {
        ModuleContext context = createModuleContext("onlyModuleInfo");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        reader.findApplicationModules()
                .doOnSuccess(infos -> {
                    assertThat(infos.size(), is(1));
                    ScanRecord scanRecord = infos.get(0);
                    assertThat(scanRecord, is(instanceOf(ModuleScanRecord.class)));
                    ModuleScanRecord moduleScanRecord = (ModuleScanRecord) scanRecord;
                    assertThat(moduleScanRecord.getModuleAnnotation(), is(notNullValue()));
                    assertThat(moduleScanRecord.getModuleAnnotation().getModuleFileName(), is("my-module.js"));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Verifies that JavaScript module definitions with only custom persisters
     * register each configured persister type and path.
     */
    @Test
    public void testOnlyCustomPersisters() {
        ModuleContext context = createModuleContext("onlyCustomPersister");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().size(), is(2));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(0).getType(),
                is("LSC_SOM"));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(0).getPersister(),
                is("persisters/lsc-som-persister.js"));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(1).getType(),
                is("LSC_SNX"));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(1).getPersister(),
                is("persisters/lsc-snx-persister.js"));
    }

    @Test
    public void testNoModuleInfo() {
        ModuleContext context = createModuleContext("noModuleInfo");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        reader.findApplicationModules()
                .doOnSuccess(infos -> assertThat(infos.size(), is(1)))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testNoHandlers() {
        ModuleContext context = createModuleContext("noHandlers");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        testReader(reader, 0, 0, 0, 0);

    }

    @Test
    public void testOnlyEvents() {
        ModuleContext context = createModuleContext("onlyEvents");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        testReader(reader, 1, 0, 0, 0);
    }

    @Test
    public void testOnlyMessages() {
        ModuleContext context = createModuleContext("onlyMessages");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        testReader(reader, 0, 1, 0, 0);
    }

    @Test
    public void testOnlyConditions() {
        ModuleContext context = createModuleContext("onlyConditions");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        testReader(reader, 0, 0, 1, 0);
    }

    @Test
    public void testOnlyTransitions() {
        ModuleContext context = createModuleContext("onlyTransitions");
        JsDefinitionReader reader = new JsDefinitionReader(context, logger);
        testReader(reader, 0, 0, 0, 1);
    }

    private void testReader(JsDefinitionReader reader, int numEvents, int numMessage, int numCondition,
                            int numTransition) {

        reader.findEventHandlers()
                .doOnSuccess(records -> assertThat(records.size(), is(numEvents)))
                .test()
                .assertNoErrors();

        reader.findMessageHandlers()
                .doOnSuccess(records -> assertThat(records.size(), is(numMessage)))
                .test()
                .assertNoErrors();

        reader.findConditionHandlers()
                .doOnSuccess(records -> assertThat(records.size(), is(numCondition)))
                .test()
                .assertNoErrors();

        reader.findTransitionHandlers()
                .doOnSuccess(records -> assertThat(records.size(), is(numTransition)))
                .test()
                .assertNoErrors();
    }

    private ModuleContext createModuleContext(String subPackage) {
        String resourcePath = "definitionReader/js/" + subPackage;
        String dir = TestUtils.getJarResourceFullPath(resourcePath);

        return ModuleContext.builder().withModuleType("JAVASCRIPT").withDeployedAt(dir).build();
    }
}
