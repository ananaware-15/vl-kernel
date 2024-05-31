package com.tracelink.dnp.sdk.polyglot.js;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.junit.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.parser.TypeReferences.MAP_STRING_OBJECT;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;

public class ObjectPromiseTest extends PromiseTestBase<ObjectPromiseTest.TestData> {

    private static final String FUNC = "testObject";

    @Test
    public void testSuccess() {
        TestData value = generateTestData();

        TestContext testContext = new TestContext(context, logger, value);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .flatMap(resp -> Json.decodeValue(resp, MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("id"), is(value.id));
                    assertThat(resp.get("name"), is(value.name));
                    assertThat(resp.get("map"), is(Json.convertValue(value.map, MAP_STRING_OBJECT).get()));
                    assertThat(resp.get("special"), is(value.map.get("0").map.get("0")));
                    assertThat(resp.get("value"), is(value.toMap()));

                    var embedded = Json.convertValue(resp.get("embedded"), TestDataEmbedded.class).get();
                    assertThat(embedded, is(value.map.get("0")));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        List<String> logs = captureLogs(2, FUNC);
        assertThat(logs.get(0), startsWith(String.format("Success: %d %s", value.id, value.name)));
    }

    @Test
    public void testError() {
        TestContext testContext = new TestContext(context, logger, EXCEPTION_CLASS, EXPECTED_ERROR);
        testError(FUNC, testContext);
    }

    private static TestData generateTestData() {
        int id = RandomUtils.nextInt(200, 500);
        String name = RandomStringUtils.randomAlphanumeric(10);
        var map = IntStream.range(0, RandomUtils.nextInt(3, 5))
                .mapToObj(idx -> Pair.of(String.valueOf(idx), generateTestDataEmbedded()))
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
        return new TestData(id, name, map);
    }

    private static TestDataEmbedded generateTestDataEmbedded() {
        var map = IntStream.range(0, RandomUtils.nextInt(5, 7))
                .mapToObj(idx -> Pair.of(String.valueOf(idx), (Object) RandomStringUtils.randomAlphanumeric(30)))
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
        return new TestDataEmbedded(map);
    }

    @PolyglotHostObject
    public static class TestContext extends BaseTestContext<TestData> {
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
            Single<TestData> result = doWork()
                    .delay(500, TimeUnit.MILLISECONDS)
                    .doOnEvent((ign, ex) -> logger.debug("DoWork complete ({})", ex == null ? "success" : "error"));

            var promise = new ObjectPromise<>(context, logger, result);
            return promise.toPromise();
        }

        private Single<TestData> doWork() {
            return isSuccess()
                    ? Single.fromCallable(() -> successValue)
                    : getError();
        }
    }

    @SuppressWarnings("unused")
    public static class TestData {
        private int id;
        private String name;
        private Map<String, TestDataEmbedded> map;

        public TestData() {
        }

        public TestData(int id, String name, Map<String, TestDataEmbedded> map) {
            this.id = id;
            this.name = name;
            this.map = map;
        }

        public int getId() {
            return id;
        }

        public void setId(int id) {
            this.id = id;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public Map<String, TestDataEmbedded> getMap() {
            return map;
        }

        public void setMap(Map<String, TestDataEmbedded> map) {
            this.map = map;
        }

        @JsonIgnore
        public Map<String, Object> toMap() {
            return Json.convertValue(this, MAP_STRING_OBJECT).orElseThrow(RuntimeException::new);
        }
    }

    @SuppressWarnings("unused")
    public static class TestDataEmbedded {
        private Map<String, Object> map;

        public TestDataEmbedded() {
        }

        public TestDataEmbedded(Map<String, Object> map) {
            this.map = map;
        }

        public Map<String, Object> getMap() {
            return map;
        }

        public void setMap(Map<String, Object> map) {
            this.map = map;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }

            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            TestDataEmbedded that = (TestDataEmbedded) other;
            return new EqualsBuilder().append(map, that.map).isEquals();
        }

        @Override
        public int hashCode() {
            return new HashCodeBuilder(17, 37).append(map).toHashCode();
        }
    }
}
