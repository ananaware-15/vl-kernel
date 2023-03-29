package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.models.moduledef.DataObject;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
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

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpApplicationModuleHolderJsTest extends JsTestBase {

    private ReferencedObject<GraalContext> context;
    private ApplicationCoordinator applicationCoordinator;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        context = ContextPoolHelper.borrowContext();
        moduleContext = ModuleContext.builder(moduleContext)
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/module1"))
                .build();

        EventBus eventBus = Mockito.mock(EventBus.class);
        Mockito.when(eventBus.unregisterCodec(anyString())).thenReturn(eventBus);
        Mockito.when(eventBus.registerCodec(any())).thenReturn(eventBus);

        Vertx vertx = Mockito.mock(Vertx.class);
        Mockito.when(vertx.eventBus()).thenReturn(eventBus);

        applicationCoordinator = ApplicationCoordinator.builder()
                .withVertx(vertx)
                .withModuleContext(moduleContext)
                .withMessenger(new VerticleMessenger())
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
        testOnStart(null);
    }

    @Test
    public void testOnStartNewJs() {
        testOnStart(applicationCoordinator);
    }

    @Test
    public void testOnFinish() {
        testOnFinish(null);
    }

    @Test
    public void testOnFinishNewJs() {
        testOnFinish(applicationCoordinator);
    }

    @Test
    public void testOnConfigChange() {
        testOnConfigChange(null);
    }

    @Test
    public void testOnConfigChangeNewJs() {
        testOnConfigChange(applicationCoordinator);
    }

    @Test
    public void testOnHealthCheck() {
        testOnHealthCheck(null);
    }

    @Test
    public void testOnHealthCheckNewJs() {
        testOnHealthCheck(applicationCoordinator);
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

    private void testOnStart(ApplicationCoordinator coordinator) {
        var pair = setupAppCallback(coordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onStart(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).transport();
    }

    private void testOnFinish(ApplicationCoordinator coordinator) {
        var pair = setupAppCallback(coordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onFinish(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }

    private void testOnConfigChange(ApplicationCoordinator coordinator) {
        var pair = setupAppCallback(coordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onConfigChange(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }

    private void testOnHealthCheck(ApplicationCoordinator coordinator) {
        var pair = setupAppCallback(coordinator);
        DnpApplicationModuleHolderJs jsModule = pair.getLeft();
        DnpContextJs dnpContextJs = pair.getRight();

        jsModule.onHealthCheck(dnpContextJs).test().awaitCount(1).assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }

    private DnpApplicationModuleHolderJs createHolder(ModuleScanRecord record, ApplicationCoordinator coordinator) {
        return new DnpApplicationModuleHolderJs(moduleContext, record, coordinator,
                ContextPoolHelper::getGraalContextPoolForHandler);
    }

    private Pair<DnpApplicationModuleHolderJs, DnpContextJs> setupAppCallback(ApplicationCoordinator coordinator) {
        ModuleInformation moduleAnnotation = new ModuleInformation();
        moduleAnnotation.setModuleFileName("mod.js");

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleAnnotation);
        DnpApplicationModuleHolderJs jsModule = createHolder(record, coordinator);

        DnpContextJs dnpContextJs = Mockito.spy(new DnpContextJs(dnpContext, moduleContext).init(context));
        return Pair.of(jsModule, dnpContextJs);
    }
}