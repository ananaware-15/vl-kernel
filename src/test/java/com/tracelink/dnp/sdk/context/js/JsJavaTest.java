package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.LoggerFactory;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.Vertx;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.ByteBuffer;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JsJavaTest extends JsTestBase {

    private ReferencedObject<GraalContext> contextRef;
    private Vertx testVertx;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        contextRef = ContextPoolHelper.borrowContext();
        testVertx = Vertx.vertx();
    }

    @After
    public void afterEach() {
        testVertx.close();

        if (contextRef != null) {
            contextRef.release();
            contextRef = null;
        }

        super.afterEach();
    }

    @Test
    public void testToPromiseArrayBuffer() {
        //This test is also intended to test the "java.lang.IllegalStateException:
        //Multi threaded access requested by thread Thread[pool-2-thread-8,5,main] but is not allowed for language(s) js."
        //when the "Promise.then" part returns an arraybuffer
        ModuleContext moduleContext = ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName("test")
                .withModuleName("modName")
                .withBuildName("buildName")
                .withDeployedAt(".")
                .build();

        ContextLogger logger = LoggerFactory.createStartUpLogger(this.getClass(), moduleContext);

        //adding custom Computation and IO thread pools so the "then" implementation of a promise can switch to an IO thread
        var vertxEventLoopScheduler = RxHelper.scheduler(testVertx.getDelegate());
        RxJavaPlugins.setComputationSchedulerHandler(scheduler -> vertxEventLoopScheduler);

        GraalContext context = contextRef.data();
        JsJava jsJava = new JsJava();
        jsJava.init(context, moduleContext, logger);

        String expectedValue = "Hello this is only a test";
        ByteBuffer byteBuffer = ByteBuffer.wrap(expectedValue.getBytes());
        Value val = jsJava.toPromiseArrayBuffer(Single.just(byteBuffer));

        ProxyExecutable onResolve = onResoleArguments -> {
            Value arg = onResoleArguments[0];
            context.getBindings("js").putMember("arrayBuffer", arg);
            var res = context.getContext().eval("js",
                    "String.fromCharCode.apply(null, new Uint8Array(arrayBuffer))");
            return res.asString();
        };

        Value result = val.invokeMember("then", onResolve);
        assertThat(result, is(notNullValue()));
        String resultStr = result.toString();
        assertThat(resultStr, containsString("Promise"));
        assertThat(resultStr, containsString("resolved"));
        assertThat(resultStr, containsString(expectedValue));
    }
}