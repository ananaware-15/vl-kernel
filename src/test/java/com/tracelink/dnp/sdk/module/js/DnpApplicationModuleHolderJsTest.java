package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJsImpl;
import com.tracelink.dnp.sdk.utils.JsUtils;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class DnpApplicationModuleHolderJsTest extends JsTestBase {
    private final DnpApplicationModuleHolderJs jsModule = new DnpApplicationModuleHolderJs(
            "module1",
            JsUtils.getJarResourceFullPath("js/module1/module.js"));

    @Test
    public void onStart() {
        DnpContextJsImpl dnpContextJs = Mockito.spy(new DnpContextJsImpl(dnpContext).init(createContext()));
        jsModule.onStart(dnpContextJs);
        Mockito.verify(dnpContextJs, Mockito.times(1)).transport();
    }

    @Test
    public void onFinish() {
        DnpContextJsImpl dnpContextJs = Mockito.spy(new DnpContextJsImpl(dnpContext).init(createContext()));
        jsModule.onFinish(dnpContextJs);
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }
}