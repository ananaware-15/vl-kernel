package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JsEntityTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/entity/entityTest.js";

    private ScheduledExecutorService executorService;

    public JsEntityTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        executorService = Executors.newSingleThreadScheduledExecutor();
        setupVertxTimerMocks(executorService);
    }

    @After
    public void afterEach() {
        executorService.shutdown();
        boolean term = Try.of(() -> executorService.awaitTermination(5, TimeUnit.SECONDS))
                .onFailure(Throwable::printStackTrace)
                .orElse(false);

        assertThat(term, is(true));

        super.afterEach();
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteSuccess() {
        JsEntityWrapper jsEntity = createWrapper("handleEventAsync");
        asyncExecuteSuccess(jsEntity, "asyncExec-");
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteSuccessEmtpyReturn() {
        String msg = "empty";
        String event = createEvent(msg);

        JsEntityWrapper jsEntity = createWrapper("handleEventAsync");
        jsEntity.asyncExecute(event)
                .doOnSuccess(str -> {
                    assertThat(str, is(not(emptyOrNullString())));
                    Map<String, Object> map =
                            Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.isEmpty(), is(true));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    private void asyncExecuteSuccess(JsEntityWrapper jsEntity, String prefix) {
        String msg = uuid();
        String event = createEvent(msg);

        jsEntity.asyncExecute(event)
                .doOnSuccess(str -> {
                    assertThat(str, is(not(emptyOrNullString())));
                    Map<String, Object> map =
                            Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());
                    assertThat(map.get("message"), is(prefix + msg));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertNoErrors();
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteFail() {
        JsEntityWrapper jsEntity = createWrapper("handleEventAsync");
        asyncExecuteFail(jsEntity);
    }

    private void asyncExecuteFail(JsEntityWrapper jsEntity) {
        String msg = "fail";
        String event = createEvent(msg);

        jsEntity.asyncExecute(event)
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(BadRequestException.class)));
                    assertThat(ex.getMessage(), is(msg));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(BadRequestException.class);
    }

    @Test(timeout = TIMEOUT)
    public void asyncExecuteReject() {
        JsEntityWrapper jsEntity = createWrapper("handleEventAsync");
        asyncExecuteReject(jsEntity);
    }

    private void asyncExecuteReject(JsEntityWrapper jsEntity) {
        String msg = "reject";
        String event = createEvent(msg);

        jsEntity.asyncExecute(event)
                .doOnError(ex -> {
                    assertThat(ex, is(instanceOf(BadRequestException.class)));
                    assertThat(ex.getMessage(), is(msg));
                })
                .test()
                .awaitDone(5, TimeUnit.SECONDS)
                .assertError(BadRequestException.class);
    }

    @Test(timeout = TIMEOUT)
    public void loadTest() {
        // This test runs the above tests repeatedly, reusing the same Context over and over
        JsEntityWrapper jsEntity = createWrapper("handleEventSimple");
        JsEntityWrapper jsEntityAsync = createWrapper("handleEventAsync");

        AtomicInteger numExec = new AtomicInteger();
        AtomicInteger numAsyncExec = new AtomicInteger();

        final int count = 50;
        IntStream.range(0, count).forEach(i -> {
            switch (i % 5) {
                case 0:
                    numExec.incrementAndGet();
                    asyncExecuteSuccess(jsEntity, "exec-");
                    break;

                case 1:
                    numExec.incrementAndGet();
                    asyncExecuteFail(jsEntity);
                    break;

                case 2:
                    numAsyncExec.incrementAndGet();
                    asyncExecuteSuccess(jsEntityAsync, "asyncExec-");
                    break;

                case 3:
                    numAsyncExec.incrementAndGet();
                    asyncExecuteFail(jsEntityAsync);
                    break;

                case 4:
                    numAsyncExec.incrementAndGet();
                    asyncExecuteReject(jsEntityAsync);
                    break;
            }
        });

        assertThat(numExec.get() + numAsyncExec.get(), is(count));
    }

    private JsEntityWrapper createWrapper(String functionName) {
        return new JsEntityWrapper(dnpContextJs, createEntity(functionName), functionName);
    }

    private String createEvent(String message) {
        return Try.success(message)
                .map((Function<String, HelloRequest>) HelloRequest::new)
                .flatMap(Json::encode)
                .getOrElseGet(ex -> message);
    }

    private static class JsEntityWrapper {
        private final DnpContextJs dnpContextJs;
        private final JsEntity jsEntity;
        private final String functionName;

        public JsEntityWrapper(DnpContextJs dnpContextJs, JsEntity jsEntity, String functionName) {
            this.dnpContextJs = dnpContextJs;
            this.jsEntity = jsEntity;
            this.functionName = functionName;
        }

        public Single<String> asyncExecute(String event) {
            return jsEntity.asyncExecute(
                    ContextPoolHelper.getGraalContextPoolForHandler(),
                    dnpContextJs,
                    functionName,
                    event);
        }
    }
}
