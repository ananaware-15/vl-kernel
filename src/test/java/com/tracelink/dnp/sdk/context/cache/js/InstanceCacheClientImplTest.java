package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.elasticsearch.mock.orig.Mockito;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class InstanceCacheClientImplTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/cache/cacheTestRename.js";
    private JsTestEntity jsEntity;

    public InstanceCacheClientImplTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        DnpContextRx contextSpy = Mockito.spy(dnpContext);
        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
    }

    @Test
    public void testCreateCacheAndReturnValue() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        asyncExecute(request)
                .doOnSuccess(x -> {
                    System.out.println("JS RESPONSE: " + x);
                })
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }

}