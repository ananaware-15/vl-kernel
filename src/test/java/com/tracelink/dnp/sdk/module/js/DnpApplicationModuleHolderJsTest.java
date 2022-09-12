package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.models.moduledef.DataObject;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(FeatureToggleClient.class)
public class DnpApplicationModuleHolderJsTest extends JsTestBase {

    private ReferencedObject<GraalContext> context;
    private DnpApplicationModuleHolderJs jsModule;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        context = ContextPoolHelper.borrowContext();
        moduleContext = ModuleContext.builder(moduleContext)
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/module1"))
                .build();

        ModuleInformation moduleAnnotation = new ModuleInformation();
        moduleAnnotation.setModuleFileName("mod.js");

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleAnnotation);

        jsModule = new DnpApplicationModuleHolderJs(moduleContext, record, ContextPoolHelper::getGraalContextPoolForHandler);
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
    public void onStart() {
        DnpContextJs dnpContextJs = Mockito.spy(new DnpContextJs(dnpContext, moduleContext).init(context));
        jsModule.onStart(dnpContextJs).test().assertNoErrors();
        Mockito.verify(dnpContextJs, Mockito.times(1)).transport();
    }

    @Test
    public void onFinish() {
        DnpContextJs dnpContextJs = Mockito.spy(new DnpContextJs(dnpContext, moduleContext).init(context));
        jsModule.onFinish(dnpContextJs).test().assertNoErrors();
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

        var holderJs = new DnpApplicationModuleHolderJs(moduleContext, record, ContextPoolHelper::getGraalContextPoolForHandler);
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

        var holderJs = new DnpApplicationModuleHolderJs(moduleContext, record, ContextPoolHelper::getGraalContextPoolForHandler);
        assertThat(holderJs.dataObjects().size(), is(3));
    }

    @Test
    public void testNullLinkingOff() {
        ModuleInformation moduleInformation = new ModuleInformation();
        moduleInformation.setModuleFileName("mod.js");
        moduleInformation.setLinkingOff(null);

        ModuleScanRecord record = PowerMockito.mock(ModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleInformation);

        var holderJs = new DnpApplicationModuleHolderJs(moduleContext, record, ContextPoolHelper::getGraalContextPoolForHandler);
        assertThat(holderJs.linkingOff().size(), is(0));
    }
}