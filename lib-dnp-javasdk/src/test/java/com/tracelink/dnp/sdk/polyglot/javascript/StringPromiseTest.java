package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.polyglot.js.StringPromise;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class StringPromiseTest extends PromiseTestBase<String> {

    private static final String FUNC = "testString";

    @Test
    public void testSuccess() {
        String value = uuid();

        TestContext testContext = new TestContext(context, logger, value);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("value"), is(value));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        List<String> logs = captureLogs(2, FUNC);
        assertThat(logs.get(0), is("Success: " + value));
    }

    @Test
    public void testError() {
        TestContext testContext = new TestContext(context, logger, EXCEPTION_CLASS, EXPECTED_ERROR);
        testError(FUNC, testContext);
    }

    @PolyglotHostObject
    public static class TestContext extends BaseTestContext<String> {

        private final String successValue;

        TestContext(PolyglotContext context, ContextLogger logger, String successValue) {
            super(context, logger);
            this.successValue = successValue;
        }

        TestContext(PolyglotContext context,
                    ContextLogger logger,
                    Class<? extends Throwable> exceptionClass,
                    String exceptionText) {
            super(context, logger, exceptionClass, exceptionText);
            this.successValue = null;
        }

        @HostAccess.Export
        public Value getValue() {
            Single<String> result = doWork()
                    .delay(500, TimeUnit.MILLISECONDS)
                    .doOnEvent((ign, ex) -> logger.debug("DoWork complete ({})", ex == null ? "success" : "error"));

            var promise = new StringPromise(context, logger, result);
            return promise.toPromise();
        }

        private Single<String> doWork() {
            return successValue != null
                    ? Single.fromCallable(() -> successValue)
                    : getError();
        }
    }
}
