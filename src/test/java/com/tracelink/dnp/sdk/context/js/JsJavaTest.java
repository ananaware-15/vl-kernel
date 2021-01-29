package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.sdk.utils.Utils;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.vertx.reactivex.RxHelper;
import io.vertx.reactivex.core.Vertx;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyExecutable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.ByteBuffer;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JsJavaTest extends JsTestBase {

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
                .withModuleType("js")
                .withDeployedAt(".")
                .build();
        ContextLogger logger = Utils.createStartUpLogger(this.getClass(), moduleContext);
        Vertx testVertx = Vertx.vertx();
        //adding custom Computation and IO thread pools so the "then" implementation of a promise can switch to an IO thread
        ExecutorService threadPool = Executors.newFixedThreadPool(5);
        TLThreadHelper.setThreadPoolExecutorService(threadPool);
        var vertxEventLoopScheduler = RxHelper.scheduler(testVertx.getDelegate());
        RxJavaPlugins.setComputationSchedulerHandler(scheduler -> vertxEventLoopScheduler);
        RxJavaPlugins.setIoSchedulerHandler(scheduler -> TLThreadHelper.getThreadPoolScheduler());

        GraalEngine graalEngine = new GraalEngine(testVertx, logger);
        GraalContextPool contextPool1 = GraalContextPool.builder()
                .withEngine(graalEngine)
                .withModuleContext(moduleContext)
                .withName("unit-test")
                .withLogger(logger)
                .build(GraalContextPoolBuilder.PoolType.BOTTOMLESS);

        JsJava jsJava = new JsJava();
        GraalContext context = contextPool1.borrowContext().get();
        jsJava.init(context, moduleContext);

        String expectedValue = "Hello";
        ByteBuffer byteBuffer = ByteBuffer.wrap(expectedValue.getBytes());
        Value val = jsJava.toPromiseArrayBuffer(Single.just(byteBuffer));

        ProxyExecutable onResolve = onResoleArguments -> {
            Value arg = onResoleArguments[0];
            context.getBindings("js").putMember("arrayBuffer", arg);
            var res = context.getContext().eval("js",
                    "String.fromCharCode.apply(null, new Uint8Array(arrayBuffer))");
            return res.asString();
        };

        Value thenResult = val.invokeMember("then", onResolve);
        String thenResultString = thenResult.toString();
        assertTrue(thenResultString.contains("Promise"));
        assertTrue(thenResultString.contains("resolved"));
        assertTrue(thenResultString.contains(expectedValue));

        contextPool1.returnContext(context);
        testVertx.close();
    }
}