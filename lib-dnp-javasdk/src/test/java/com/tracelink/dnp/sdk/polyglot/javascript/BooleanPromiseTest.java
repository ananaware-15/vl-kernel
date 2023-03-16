package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.polyglot.js.BooleanPromise;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class BooleanPromiseTest extends PromiseTestBase<Boolean> {

    private static final String FUNC = "testBoolean";

    @Test
    public void testSuccess() {
        Boolean value = RandomUtils.nextBoolean();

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
    public static class TestContext extends BaseTestContext<Boolean> {

        private final Boolean successValue;

        TestContext(PolyglotContext context, ContextLogger logger, Boolean successValue) {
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
            Single<Boolean> result = doWork()
                    .delay(500, TimeUnit.MILLISECONDS)
                    .doOnEvent((ign, ex) -> logger.debug("DoWork complete ({})", ex == null ? "success" : "error"));

            var promise = new BooleanPromise(context, logger, result);
            return promise.toPromise();
        }

        private Single<Boolean> doWork() {
            return isSuccess()
                    ? Single.fromCallable(() -> successValue)
                    : getError();
        }
    }
}
