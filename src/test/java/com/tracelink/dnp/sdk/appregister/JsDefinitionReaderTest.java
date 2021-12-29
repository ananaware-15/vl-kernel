package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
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
                    assertThat(scanRecord, is(instanceOf(JsModuleScanRecord.class)));
                    JsModuleScanRecord moduleScanRecord = (JsModuleScanRecord) scanRecord;
                    assertThat(moduleScanRecord.getModuleAnnotation(), is(notNullValue()));
                    assertThat(moduleScanRecord.getModuleAnnotation().getModuleFileName(), is("my-module.js"));
                })
                .test()
                .assertNoErrors();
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

    private void testReader(JsDefinitionReader reader, int numEvents, int numMessage, int numCondition, int numTransition) {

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
        String dir = JsUtils.getJarResourceFullPath(resourcePath);

        return ModuleContext.builder().withModuleType("JAVASCRIPT").withDeployedAt(dir).build();
    }
}
