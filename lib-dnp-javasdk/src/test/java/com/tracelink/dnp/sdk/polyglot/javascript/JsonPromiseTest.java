package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.polyglot.js.JsonPromise;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class JsonPromiseTest extends PromiseTestBase<String> {

    private static final String FUNC = "testJson";

    @Test
    public void testSuccess() {
        TestData value = new TestData();

        TestContext testContext = new TestContext(context, logger, value);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("id"), is(value.id));
                    assertThat(resp.get("name"), is(value.name));
                    assertThat(resp.get("value"), is(value.toMap()));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        List<String> logs = captureLogs(2, FUNC);
        assertThat(logs.get(0), is(String.format("Success: %d %s %s", value.id, value.name, value)));
    }

    @Test
    public void testError() {
        TestContext testContext = new TestContext(context, logger, EXCEPTION_CLASS, EXPECTED_ERROR);
        testError(FUNC, testContext);
    }

    @PolyglotHostObject
    public static class TestContext extends BaseTestContext<String> {

        private final TestData successValue;

        TestContext(PolyglotContext context, ContextLogger logger, TestData successValue) {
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

            var promise = new JsonPromise(context, logger, result);
            return promise.toPromise();
        }

        private Single<String> doWork() {
            return successValue != null
                    ? Json.encode(successValue).toSingle()
                    : getError();
        }
    }

    public static class TestData {
        private final int id;
        private final String name;

        public TestData() {
            this.id = RandomUtils.nextInt(200, 500);
            this.name = RandomStringUtils.randomAlphanumeric(10);
        }

        public int getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        public Map<String, Object> toMap() {
            return Map.of("id", id, "name", name);
        }

        @Override
        public String toString() {
            return Json.encode(this).orElse(toMap().toString());
        }
    }
}
