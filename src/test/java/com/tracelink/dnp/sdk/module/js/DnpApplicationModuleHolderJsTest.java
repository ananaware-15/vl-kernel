package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.sdk.appregister.JsModuleScanRecord;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.models.js.DnpJsYml.JsTLApplicationModuleAnnotation;
import com.tracelink.dnp.sdk.utils.JsUtils;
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

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpApplicationModuleHolderJsTest extends JsTestBase {

    private GraalContext context;
    private DnpApplicationModuleHolderJs jsModule;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        context = createContext();
        moduleContext = ModuleContext.builder(moduleContext)
                .withDeployedAt(JsUtils.getJarResourceFullPath("js/module1"))
                .build();

        JsTLApplicationModuleAnnotation moduleAnnotation = new JsTLApplicationModuleAnnotation();
        moduleAnnotation.setEntry("mod.js");

        JsModuleScanRecord record = PowerMockito.mock(JsModuleScanRecord.class);
        PowerMockito.when(record.getModuleAnnotation()).thenReturn(moduleAnnotation);

        jsModule = new DnpApplicationModuleHolderJs(moduleContext, createGraalContextPool(), record);
    }

    @After
    public void afterEach() {
        if (context != null) {
            returnContext(context);
            context = null;
        }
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
}