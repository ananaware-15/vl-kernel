package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.lang.annotation.Annotation;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({DefaultMetricRegistry.class})
public class GraalContextTest extends JsTestBase {

    private static final String scriptLocationBase = "src/test/resources/js/pool/";

    private final Map<String, String> buildOptions =
            Map.of(GraalEngine.ContextBuildOption.SKIP_FILE_WRITE, "true");
    private ContextLogger contextLogger;
    private GraalEngine graalEngine;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        contextLogger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        List<Class<? extends Annotation>> allowAccess = Collections.singletonList(HostExport.class);
        graalEngine = new GraalEngine(vertx, contextLogger, allowAccess).withBuildOptions(buildOptions);
    }

    @Test
    public void testReuseContext() throws Throwable {
        GraalContext context = graalEngine.newContext();

        String now1 = executeAndTest(context, 1);
        Thread.sleep(250);

        String now2 = executeAndTest(context, 2);
        assertThat(now2, is(not(now1)));
        Thread.sleep(250);

        String now3 = executeAndTest(context, 1);
        assertThat(now3, is(not(now1)));
        assertThat(now3, is(not(now2)));
    }

    private String executeAndTest(GraalContext context, int scriptIdx) {
        String scriptName = "handleEvent" + scriptIdx + ".js";
        String message = "handleEvent-" + scriptIdx;

        Map<String, Object> result = execute(context, scriptName)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .values()
                .get(0);
        assertThat(result.get("message"), is(message));

        String now = Optional.ofNullable(result.get("now")).map(String.class::cast).orElse("");
        assertThat(now, is(not(emptyOrNullString())));
        contextLogger.info("Now from {} : {}", scriptName, now);
        return now;
    }

    private Single<Map<String, Object>> execute(GraalContext context, String scriptName) {
        GenericReferencedObjectPool<GraalContext> contextPool = createPool(context);

        String funcName = "handleEvent";
        String sourceLocation = Path.of(scriptLocationBase, scriptName).toString();
        JsEntity entity = new JsEntity(sourceLocation, Collections.singletonList(funcName));
        return entity.asyncExecute(contextPool, dnpContextJs, funcName)
                .flatMap(json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle());
    }

    @SuppressWarnings("unchecked")
    private GenericReferencedObjectPool<GraalContext> createPool(GraalContext context) {

        ReferencedObject<GraalContext> refObject = PowerMockito.mock(ReferencedObject.class);
        PowerMockito.when(refObject.data()).thenReturn(context);
        PowerMockito.when(refObject.release()).thenReturn(true);

        GenericReferencedObjectPool<GraalContext> pool = PowerMockito.mock(GenericReferencedObjectPool.class);
        PowerMockito.when(pool.borrowObject()).thenReturn(Try.success(refObject));
        PowerMockito.when(pool.borrowObject(any(ContextLogger.class))).thenReturn(Try.success(refObject));

        return pool;
    }
}
