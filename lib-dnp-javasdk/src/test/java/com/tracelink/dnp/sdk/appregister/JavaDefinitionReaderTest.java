package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class JavaDefinitionReaderTest {

    private ContextLogger logger;
    private AnnotationProcessor annotationProcessor;
    private final String basePackageName = "";

    @Before
    public void beforeEach() {
        logger = UnitTestUtils.createUnitTestLogger(getClass());
        annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
    }

    @Test
    public void testModuleInfo() {
        ModuleContext context = createModuleContext("onlyModuleInfo");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        reader.findApplicationModules()
                .doOnSuccess(infos -> {
                    assertThat(infos.size(), is(1));
                    ScanRecord scanRecord = infos.get(0);
                    assertThat(scanRecord, is(instanceOf(ModuleScanRecord.class)));
                    ModuleScanRecord moduleScanRecord = (ModuleScanRecord) scanRecord;
                    assertThat(moduleScanRecord.getModuleAnnotation(), is(notNullValue()));
                    assertThat(moduleScanRecord.getModuleAnnotation().getModuleFileName(), is("com.tracelink.dnp.sdk.appregister.testCases.dnprx.AppModule"));
                })
                .test()
                .assertNoErrors();
    }

    /**
     * Verifies that Java module definitions with only custom persisters
     * register each configured persister type and implementation class.
     */
    @Test
    public void testOnlyCustomPersisters() {
        ModuleContext context = createModuleContext("onlyCustomPersister");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().size(), is(2));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(0).getType(),
                is("LSC_SOM"));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(0).getPersister(),
                is("com.tracelink.dnp.sdk.context.worldview.extensible."
                        + "CustomPersisterRegistryIntegrationTest$TestCustomPersister"));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(1).getType(),
                is("LSC_SNX"));
        assertThat(reader.moduleDefinition.getModuleInformation().getCustomPersisters().get(1).getPersister(),
                is("com.tracelink.dnp.sdk.context.worldview.extensible."
                        + "CustomPersisterFactoryTest$TestCustomPersister"));
    }

    @Test
    public void testNoModuleInfo() {
        ModuleContext context = createModuleContext("noModuleInfo");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        reader.findApplicationModules()
                .doOnSuccess(infos -> assertThat(infos.isEmpty(), is(true)))
                .test()
                .assertNoErrors();
    }

    @Test
    public void testNoHandlers() {
        ModuleContext context = createModuleContext("noHandlers");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        testReader(reader, 0, 0, 0, 0, 0);

    }

    @Test
    public void testOnlyEvents() {
        ModuleContext context = createModuleContext("onlyEvents");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        testReader(reader, 2, 0, 0, 0, 0);
    }

    @Test
    public void testOnlyMessages() {
        ModuleContext context = createModuleContext("onlyMessages");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        testReader(reader, 0, 2, 0, 0, 0);
    }

    @Test
    public void testOnlyConditions() {
        ModuleContext context = createModuleContext("onlyConditions");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        testReader(reader, 0, 0, 1, 0, 0);
    }

    @Test
    public void testOnlyTransitions() {
        ModuleContext context = createModuleContext("onlyTransitions");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        testReader(reader, 0, 0, 0, 1, 0);
    }

    @Test
    public void testOnlyErrorMessages() {
        ModuleContext context = createModuleContext("onlyErrorMessages");
        JavaDefinitionReader reader = new JavaDefinitionReader(context, logger, annotationProcessor, basePackageName);
        testReader(reader, 0, 0, 0, 0, 2);
    }

    private void testReader(JavaDefinitionReader reader, int numEvents, int numMessage, int numCondition,
                            int numTransition, int numErrorMessages) {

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

        reader.findErrorMessageHandlers()
                .doOnSuccess(records -> assertThat(records.size(), is(numErrorMessages)))
                .test()
                .assertNoErrors();
    }

    private ModuleContext createModuleContext(String subPackage) {
        String resourcePath = "definitionReader/java/" + subPackage;
        String dir = TestUtils.getJarResourceFullPath(resourcePath);

        return ModuleContext.builder().withModuleType("JAVA").withDeployedAt(dir).build();
    }
}
