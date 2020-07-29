package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class})
public class DnpApplicationModuleHolderJsTest extends JsTestBase {
    private final DnpApplicationModuleHolderJs jsModule = new DnpApplicationModuleHolderJs(
            "module1",
            JsUtils.getJarResourceFullPath("js/module1/module.js"),
            createGraalContextPool());

    @Test
    public void onStart() {
        DnpContextJs dnpContextJs = Mockito.spy(new DnpContextJs(dnpContext).init(createContext()));
        jsModule.onStart(dnpContextJs);
        Mockito.verify(dnpContextJs, Mockito.times(1)).transport();
    }

    @Test
    public void onFinish() {
        DnpContextJs dnpContextJs = Mockito.spy(new DnpContextJs(dnpContext).init(createContext()));
        jsModule.onFinish(dnpContextJs);
        Mockito.verify(dnpContextJs, Mockito.times(1)).headers();
    }
}