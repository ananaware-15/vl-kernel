package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.models.moduledef.DataObject;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpApplicationModuleHolderJsTest extends JsTestBase {

    private ReferenceCountedEnvelope<PolyglotContext> context;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        TestUtils.setupMicrometerMetrics();

        context = ContextPoolHelper.borrowContext();
        moduleContext = ModuleContext.builder(moduleContext)
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName(getClass().getSimpleName())
                .withDeployedAt(TestUtils.getJarResourceFullPath("js/module1"))
                .build();

        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, metricRegistry);

        applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(vertx)
                .withMessenger(new VerticleMessenger(vertx, moduleContext, contextLogger))
                .withMetricRegistry(metricRegistry)
                .withModuleInfo(moduleContext)
                .withFileSystem(fileSystem)
                .withLogger(contextLogger)
                .build()
                .get();
    }

    @After
    public void afterEach() {
        if (context != null) {
            context.release();
            context = null;
        }
        super.afterEach();
    }

    @Test
    public void testOnStart() {
        var pair = setupAppCallback(applicationCoordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onStart(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).transport();
    }

    @Test
    public void testOnFinish() {
        var pair = setupAppCallback(applicationCoordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onFinish(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }

    @Test
    public void testOnConfigChange() {
        var pair = setupAppCallback(applicationCoordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onConfigChange(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }

    @Test
    public void testOnHealthCheck() {
        var pair = setupAppCallback(applicationCoordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onHealthCheck(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }

    @Test
    public void testDataObjectsNullTypes() {
        DataObject dataObject = new DataObject();
        dataObject.setTypes(null);
        dataObject.setRelationships(Arrays.asList("rel-1", "rel-2"));

        ModuleInformation moduleInformation = new ModuleInformation();
        moduleInformation.setModuleFileName("mod.js");
        moduleInformation.setDataObjects(dataObject);

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleInformation);

        var holderJs = createHolder(record, null);
        assertThat(holderJs.dataObjects().size(), is(2));
    }

    @Test
    public void testDataObjectsNullRelationships() {
        DataObject dataObject = new DataObject();
        dataObject.setTypes(Arrays.asList("type-1", "type-2", "type-3"));
        dataObject.setRelationships(null);

        ModuleInformation moduleInformation = new ModuleInformation();
        moduleInformation.setModuleFileName("mod.js");
        moduleInformation.setDataObjects(dataObject);

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleInformation);

        var holderJs = createHolder(record, null);
        assertThat(holderJs.dataObjects().size(), is(3));
    }

    @Test
    public void testNullLinkingOff() {
        ModuleInformation moduleInformation = new ModuleInformation();
        moduleInformation.setModuleFileName("mod.js");
        moduleInformation.setLinkingOff(null);

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleInformation);

        var holderJs = createHolder(record, null);
        assertThat(holderJs.linkingOff().size(), is(0));
    }

    private DnpApplicationModuleHolderJs createHolder(ModuleScanRecord record, ApplicationCoordinator coordinator) {
        return new DnpApplicationModuleHolderJs(moduleContext, record, coordinator);
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private Pair<DnpApplicationModuleHolderJs, DnpContextJs> setupAppCallback(ApplicationCoordinator coordinator) {
        ModuleInformation moduleAnnotation = new ModuleInformation();
        moduleAnnotation.setModuleFileName("mod.js");

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleAnnotation);
        DnpApplicationModuleHolderJs jsModule = createHolder(record, coordinator);

        DnpContextJs dnpContextJs = new DnpContextJs(dnpContext, moduleContext);
        dnpContextJs.initialize(context).blockingGet();
        return Pair.of(jsModule, Mockito.spy(dnpContextJs));
    }
}