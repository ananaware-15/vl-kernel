package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.polyglot.js.EmptyPromise;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

public class EmptyPromiseTest extends PromiseTestBase<Void> {

    private static final String FUNC = "testEmpty";

    @Test
    public void testSuccess() {
        TestContext testContext = new TestContext(context, logger);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("value"), is(nullValue()));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        List<String> logs = captureLogs(2, FUNC);
        assertThat(logs.get(0), is("Success: null"));
    }

    @Test
    public void testError() {
        TestContext testContext = new TestContext(context, logger, EXCEPTION_CLASS, EXPECTED_ERROR);
        testError(FUNC, testContext);
    }

    @PolyglotHostObject
    public static class TestContext extends BaseTestContext<Void> {

        TestContext(PolyglotContext context, ContextLogger logger) {
            super(context, logger);
        }

        TestContext(PolyglotContext context,
                    ContextLogger logger,
                    Class<? extends Throwable> exceptionClass,
                    String exceptionText) {
            super(context, logger, exceptionClass, exceptionText);
        }

        @HostAccess.Export
        public Value getValue() {
            Completable result = doWork()
                    .delay(500, TimeUnit.MILLISECONDS)
                    .doOnEvent(ex -> logger.debug("DoWork complete ({})", ex == null ? "success" : "error"));

            var promise = new EmptyPromise(context, logger, result);
            return promise.toPromise();
        }

        private Completable doWork() {
            return isSuccess()
                    ? Completable.complete()
                    : getCompletableError();
        }
    }
}
