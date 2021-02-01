package com.tracelink.dnp.sdk.networkadminclient;

import com.google.common.cache.CacheStats;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.networkadministration.getsolutionidresponsev1.NetworkAdministrationGetSolutionIdResponseV1;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class SolutionIdCacheTest {

    private static final String SOLUTION_ID = "xyz";
    private static final String APP_NAME_1 = "pim";
    private static final String APP_NAME_2 = "pie";
    private static final String APP_NAME_3 = "apt";
    private static final String APP_NAME_4 = "spi";
    private static final String OWNER_ID = "prometheus";
    private static final String PROCESS_NETWORK_ID = "12345";
    private static final NetworkAdministrationGetSolutionIdResponseV1 MOCKED_RESPONSE =
            new NetworkAdministrationGetSolutionIdResponseV1().withSolutionId(SOLUTION_ID);

    @BeforeClass
    public static void before() {
        System.setProperty("local", "false"); // cache is not utilized when running locally
        SolutionIdCache.clear();
    }

    @AfterClass
    public static void after() {
        SolutionIdCache.clear();
    }

    @Test
    public void testGetSolutionId() {
        ContextLogger mockedContextLogger = new MockedContextLogger();

        // Test Non-RX logic
        EventClient mockedEventClient = new MockedEventClient();
        Single.fromCallable(() -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                                mockedEventClient, mockedContextLogger)
                    .onSuccess(id -> { // retrieved item not yet in cache
                        assertThat(id, is(SOLUTION_ID));
                        CacheStats cacheStats = SolutionIdCache.getStats();
                        assertThat(cacheStats.hitCount(), is(0L));
                        assertThat(cacheStats.missCount(), is(1L));
                        assertThat(SolutionIdCache.getSize(), is(1L));
                    })
                    .onSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_1, OWNER_ID, PROCESS_NETWORK_ID,
                                                                   mockedEventClient, mockedContextLogger))
                    .onSuccess(id -> { // retrieved item that was just loaded to cache
                        assertThat(id, is(SOLUTION_ID));
                        CacheStats cacheStats = SolutionIdCache.getStats();
                        assertThat(cacheStats.hitCount(), is(1L));
                        assertThat(cacheStats.missCount(), is(1L));
                        assertThat(SolutionIdCache.getSize(), is(1L));
                    })
                    .onSuccess(id -> SolutionIdCache.getSolutionId(APP_NAME_2, OWNER_ID, PROCESS_NETWORK_ID,
                                                                   mockedEventClient, mockedContextLogger))
                    .onSuccess(id -> { // retrieved another item not yet in cache
                        assertThat(id, is(SOLUTION_ID));
                        CacheStats cacheStats = SolutionIdCache.getStats();
                        assertThat(cacheStats.hitCount(), is(1L));
                        assertThat(cacheStats.missCount(), is(2L));
                        assertThat(SolutionIdCache.getSize(), is(2L));
                    }))
                .test()
                .assertNoErrors();

        // Test RX logic
        EventClientRx mockedEventClientRx = new MockedEventClientRx();
        SolutionIdCache.getSolutionId(APP_NAME_3, OWNER_ID, PROCESS_NETWORK_ID,
                                      mockedEventClientRx, mockedContextLogger)
                       .doOnSuccess(id -> { // retrieved item not yet in cache
                           assertThat(id, is(SOLUTION_ID));
                           CacheStats cacheStats = SolutionIdCache.getStats();
                           assertThat(cacheStats.hitCount(), is(1L));
                           assertThat(cacheStats.missCount(), is(3L));
                           assertThat(SolutionIdCache.getSize(), is(3L));
                       })
                       .test()
                       .assertNoErrors();

        SolutionIdCache.getSolutionId(APP_NAME_3, OWNER_ID, PROCESS_NETWORK_ID,
                                      mockedEventClientRx, mockedContextLogger)
                       .doOnSuccess(id -> { // retrieved item that was just loaded to cache
                           assertThat(id, is(SOLUTION_ID));
                           CacheStats cacheStats = SolutionIdCache.getStats();
                           assertThat(cacheStats.hitCount(), is(2L));
                           assertThat(cacheStats.missCount(), is(3L));
                           assertThat(SolutionIdCache.getSize(), is(3L));
                       })
                       .test()
                       .assertNoErrors();

        SolutionIdCache.getSolutionId(APP_NAME_4, OWNER_ID, PROCESS_NETWORK_ID,
                                      mockedEventClientRx, mockedContextLogger)
                       .doOnSuccess(id -> { // retrieved another item not yet in cache
                           assertThat(id, is(SOLUTION_ID));
                           CacheStats cacheStats = SolutionIdCache.getStats();
                           assertThat(cacheStats.hitCount(), is(2L));
                           assertThat(cacheStats.missCount(), is(4L));
                           assertThat(SolutionIdCache.getSize(), is(4L));
                       })
                       .test()
                       .assertNoErrors();
    }

    @SuppressWarnings("unchecked")
    static class MockedEventClient implements EventClient {

        @Override
        public <T extends TLObject, R extends TLObject> Try<R> send(String eventName, T data, Class<R> clazz) {
            return Try.success((R) MOCKED_RESPONSE);
        }

        @Override
        public <T extends TLObject, R extends TLObject> Try<R> send(String eventName, String appName, T data, Class<R> clazz) {
            return Try.success((R) MOCKED_RESPONSE);
        }

        @Override
        public <T extends TLObject> Try<String> send(String eventName, T data) {
            return Try.success(MOCKED_RESPONSE.toString());
        }

        @Override
        public <T extends TLObject> Try<String> send(String eventName, String appName, T data) {
            return Try.success(MOCKED_RESPONSE.toString());
        }

        @Override
        public Try<String> send(String eventName, String serializedRequest) {
            return Try.success(MOCKED_RESPONSE.toString());
        }

        @Override
        public Try<String> send(String eventName, String appName, String serializedRequest) {
            return Try.success(MOCKED_RESPONSE.toString());
        }
    }

    @SuppressWarnings("unchecked")
    static class MockedEventClientRx implements EventClientRx {

        @Override
        public <T extends TLObject, R extends TLObject> Single<R> send(String eventName, T data, Class<R> clazz) {
            return Single.just((R) MOCKED_RESPONSE);
        }

        @Override
        public <T extends TLObject, R extends TLObject> Single<R> send(String eventName, String appName, T data, Class<R> clazz) {
            return Single.just((R) MOCKED_RESPONSE);
        }

        @Override
        public <T extends TLObject> Single<String> send(String eventName, T data) {
            return Single.just(MOCKED_RESPONSE.toString());
        }

        @Override
        public <T extends TLObject> Single<String> send(String eventName, String appName, T data) {
            return Single.just(MOCKED_RESPONSE.toString());
        }

        @Override
        public Single<String> send(String eventName, String serializedRequest) {
            return Single.just(MOCKED_RESPONSE.toString());
        }

        @Override
        public Single<String> send(String eventName, String appName, String serializedRequest) {
            return Single.just(MOCKED_RESPONSE.toString());
        }

        @Override
        public Single<TLObject> sendCondition(TLObject data) {
            return Single.just(MOCKED_RESPONSE);
        }

        @Override
        public Single<TLObject> sendTransition(TLObject data) {
            return Single.just(MOCKED_RESPONSE);
        }
    }

    static class MockedContextLogger implements ContextLogger {

        @Override
        public String getName() {
            return null;
        }

        @Override
        public String getLicensePlate() {
            return null;
        }

        @Override
        public void addContextParam(String key, String value) {

        }

        @Override
        public void removeContextParam(String key) {

        }

        @Override
        public ContextLogger createChildLogger() {
            return null;
        }

        @Override
        public boolean isTraceEnabled() {
            return false;
        }

        @Override
        public void trace(String msg) {

        }

        @Override
        public void trace(String format, Object arg) {

        }

        @Override
        public void trace(String format, Object arg1, Object arg2) {

        }

        @Override
        public void trace(String format, Object... arguments) {

        }

        @Override
        public void trace(String msg, Throwable t) {

        }

        @Override
        public boolean isDebugEnabled() {
            return false;
        }

        @Override
        public void debug(String msg) {

        }

        @Override
        public void debug(String format, Object arg) {

        }

        @Override
        public void debug(String format, Object arg1, Object arg2) {

        }

        @Override
        public void debug(String format, Object... arguments) {

        }

        @Override
        public void debug(String msg, Throwable t) {

        }

        @Override
        public boolean isInfoEnabled() {
            return false;
        }

        @Override
        public void info(String msg) {

        }

        @Override
        public void info(String format, Object arg) {

        }

        @Override
        public void info(String format, Object arg1, Object arg2) {

        }

        @Override
        public void info(String format, Object... arguments) {

        }

        @Override
        public void info(String msg, Throwable t) {

        }

        @Override
        public boolean isWarnEnabled() {
            return false;
        }

        @Override
        public void warn(String msg) {

        }

        @Override
        public void warn(String format, Object arg) {

        }

        @Override
        public void warn(String format, Object... arguments) {

        }

        @Override
        public void warn(String format, Object arg1, Object arg2) {

        }

        @Override
        public void warn(String msg, Throwable t) {

        }

        @Override
        public boolean isErrorEnabled() {
            return false;
        }

        @Override
        public void error(String msg) {

        }

        @Override
        public void error(String format, Object arg) {

        }

        @Override
        public void error(String format, Object arg1, Object arg2) {

        }

        @Override
        public void error(String format, Object... arguments) {

        }

        @Override
        public void error(String msg, Throwable t) {

        }
    }
}