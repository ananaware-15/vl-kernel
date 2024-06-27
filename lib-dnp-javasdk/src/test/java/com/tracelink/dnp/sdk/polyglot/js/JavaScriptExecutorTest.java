package com.tracelink.dnp.sdk.polyglot.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.logging.js.ContextLoggerJs;
import com.tracelink.dnp.sdk.polyglot.CancellationToken;
import com.tracelink.dnp.sdk.polyglot.CancellationTokenSource;
import com.tracelink.dnp.sdk.polyglot.CancellationTokenSourceMonitor;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotTestBase;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.PolyglotException;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.internal.util.reflection.Whitebox;

import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;

public class JavaScriptExecutorTest extends PolyglotTestBase {

    private static final Map<Integer, CancellationTokenMonitor> TOKENS_MAP = Maps.newConcurrentMap();
    private static final String FUNC = "handleEvent";

    private PolyglotEngine engine;
    private PolyglotContext context;

    public JavaScriptExecutorTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/executor"));
    }

    @BeforeClass
    public static void beforeAllJavaScriptExecutorTest() {
        CancellationTokenSourceMonitor monitor = new CancellationTokenSourceMonitor() {
            @Override
            public void setToken(CancellationToken token) {
                assertNotNull(token);
                TOKENS_MAP.put(token.hashCode(), new CancellationTokenMonitor(token));
                log("setToken", token);
            }

            @Override
            public void removeToken(CancellationToken token) {
                assertNotNull(token);
                TOKENS_MAP.remove(token.hashCode());
                log("clearToken", token);
            }
        };

        CancellationTokenSource.setMonitor(monitor);
    }

    private static void log(String prefix, CancellationToken token) {
        System.out.printf("[%s] %s %s\n", Thread.currentThread().getName(), prefix, token);
    }

    @AfterClass
    public static void afterAllJavaScriptExecutorTest() {
        CancellationTokenSource.setMonitor(null);
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        engine = createEngine();
        context = engine.newContext(logger);
    }

    @After
    public void afterEach() {
        boolean fail = false;
        if (!TOKENS_MAP.isEmpty()) {
            System.out.println("\nUnreleased tokens:");
            TOKENS_MAP.forEach((hash, monitor) -> System.out.printf("  %d : %s\n", hash, monitor.stackTrace));
            fail = true;
        }
        TOKENS_MAP.clear();

        close(context);
        close(engine);

        super.afterEach();
        if (fail) {
            fail("There are CancellationTokens that were never released");
        }

        // Verify every Cancellation Token was cleared
        Thread.getAllStackTraces().keySet().forEach(thread -> {
            try {
                // Get a reference to the thread locals table of the thread
                Field threadLocalsField = Thread.class.getDeclaredField("threadLocals");
                threadLocalsField.setAccessible(true);
                Object threadLocalTable = threadLocalsField.get(thread);
                if (threadLocalTable == null) {
                    return;
                }

                // Get a reference to the array holding the thread local variables inside the
                // ThreadLocalMap of the current thread
                Class<?> threadLocalMapClass = Class.forName("java.lang.ThreadLocal$ThreadLocalMap");
                Field tableField = threadLocalMapClass.getDeclaredField("table");
                tableField.setAccessible(true);

                Object table = tableField.get(threadLocalTable);
                for (int i = 0; i < Array.getLength(table); i++) {
                    // Each entry in the table array of ThreadLocalMap is an Entry object
                    // representing the thread local reference and its value
                    Object entry = Array.get(table, i);
                    if (entry != null) {
                        Field valueField = entry.getClass().getDeclaredField("value");
                        valueField.setAccessible(true);
                        Object value = valueField.get(entry);
                        assertFalse(value instanceof JavaScriptCancellationToken);
                    }
                }
            } catch (Exception ex) {
                ex.printStackTrace();
            }
        });
    }

    @Test
    public void testSimple() {
        PolyglotSource source = createCachedSource("simple.js");
        PolyglotExecutor executor = createExecutor();

        SimpleTestEvent testEvent = new SimpleTestEvent(1, "testSimple");
        TestContext testContext = new TestContext(logger);
        executor.execute(context, source, logger, 0, FUNC, testContext, testEvent)
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("id"), is(testEvent.getId()));
                    assertThat(resp.get("idx"), is(testEvent.getIdx()));
                    assertThat(resp.get("name"), is(testEvent.getName()));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> debugMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger).debug(debugMsg.capture());
        String evt = debugMsg.getValue().split("\\|")[1];

        assertThat(debugMsg.getValue(), startsWith("*** Enter handleEvent|"));
        assertThat(JsonObject.fromJson(evt).get(), is(JsonObject.mapFrom(testEvent).get()));
    }

    @Test
    public void testAsyncPromiseSuccess() {
        testAsyncSuccess("async-promise.js");
    }

    @Test
    public void testAsyncAwaitSuccess() {
        testAsyncSuccess("async-await.js");
    }

    @Test
    public void testAsyncPromiseFailure() {
        testAsyncFailure("async-promise.js");
    }

    @Test
    public void testAsyncAwaitFailure() {
        testAsyncFailure("async-await.js");
    }

    @Test
    public void testThrowsInline() {
        testError("inline", "Inline error");
    }

    @Test
    public void testThrowsError() {
        testError("error", "Error object");
    }

    @Test
    public void testThrowsTraceLinkBadRequestError() {
        testError("bad-request", "BadRequestError object");
    }

    @Test
    public void testThrowsTraceLinkNotFoundError() {
        testError("not-found", "NotFoundError object", NotFoundException.class);
    }

    @Test
    public void testAwaitAll() {
        PolyglotSource source = createCachedSource("await-all.js");
        PolyglotExecutor executor = createExecutor();

        SimpleTestEvent testEvent1 = new SimpleTestEvent(90, "Event-90");
        SimpleTestEvent testEvent2 = new SimpleTestEvent(30, "Event-30");
        SimpleTestEvent testEvent3 = new SimpleTestEvent(60, "Event-60");

        TestContextMultiResults testContext = new TestContextMultiResults(logger, context, testEvent1, testEvent2, testEvent3);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .flatMap(resp -> JsonObject.fromJson(resp).toSingle())
                .map(resp -> {
                    assertThat(resp.containsKey("resp"), is(true));
                    JsonArray array = resp.getJsonArray("resp");
                    assertThat(array.size(), is(3));

                    JsonObject result1 = array.getJsonObject(0);
                    assertThat(result1.getInteger("idx"), is(testEvent1.getIdx()));
                    assertThat(result1.getString("id"), is(testEvent1.getId()));
                    assertThat(result1.getString("name"), is(testEvent1.getName()));

                    JsonObject result2 = array.getJsonObject(1);
                    assertThat(result2.getInteger("idx"), is(testEvent2.getIdx()));
                    assertThat(result2.getString("id"), is(testEvent2.getId()));
                    assertThat(result2.getString("name"), is(testEvent2.getName()));

                    JsonObject result3 = array.getJsonObject(2);
                    assertThat(result3.getInteger("idx"), is(testEvent3.getIdx()));
                    assertThat(result3.getString("id"), is(testEvent3.getId()));
                    assertThat(result3.getString("name"), is(testEvent3.getName()));

                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> debugMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(6)).debug(debugMsg.capture());
        List<String> logs = debugMsg.getAllValues();

        // The events should have completed in time-order, not the order they were submitted
        assertThat(logs.get(0), is("*** Enter handleEvent"));
        assertThat(logs.get(1), is("*** Event-30 complete"));
        assertThat(logs.get(2), is("*** Event-60 complete"));
        assertThat(logs.get(3), is("*** Event-90 complete"));
        assertThat(logs.get(4), startsWith("*** doWork THEN took:"));

        assertThat(logs.get(5), startsWith("*** resp="));
        String json = logs.get(5).split("=")[1];
        Arrays.asList(testEvent1, testEvent2, testEvent3).forEach(event -> {
            String id = "\"id\":\"" + event.getId() + "\"";
            String idx = "\"idx\":" + event.getIdx();
            String name = "\"name\":\"" + event.getName() + "\"";
            assertThat(json, containsString(id));
            assertThat(json, containsString(idx));
            assertThat(json, containsString(name));
        });

        // Verify that the whole process took less time than waiting for each one synchronously
        String[] parts = logs.get(4).split(":");
        int took = Integer.parseInt(parts[1]);
        assertThat(took, is(lessThan(1000)));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testExecuteWithPool() {
        AtomicInteger refCount = new AtomicInteger(1);

        ReferencedObject<PolyglotContext> contextReference = Mockito.mock(ReferencedObject.class);
        Mockito.when(contextReference.data()).thenReturn(context);
        Mockito.when(contextReference.release()).thenAnswer(inv -> refCount.decrementAndGet() == 0);

        GenericReferencedObjectPool<PolyglotContext> contextPool = Mockito.mock(GenericReferencedObjectPool.class);
        Mockito.when(contextPool.borrowObject()).thenReturn(Try.success(contextReference));

        ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
        Mockito.when(configurationClient.getValue(eq("jsExecuteTimeoutMs"), anyLong(), any(Class.class))).thenReturn(0L);

        DnpGuestContext dnpContext = Mockito.mock(DnpGuestContext.class);
        Mockito.when(dnpContext.initialize(any())).thenReturn(dnpContext);
        Mockito.when(dnpContext.config()).thenReturn(configurationClient);
        Mockito.when(dnpContext.log()).thenReturn(logger);

        PolyglotSource source = createCachedSource("simple.js");
        PolyglotExecutor executor = createExecutor();

        SimpleTestEvent testEvent = new SimpleTestEvent(1, "testExecuteWithPool");
        TestContext testContext = new TestContext(logger);
        executor.execute(context, source, logger, 0, FUNC, testContext, testEvent)
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("id"), is(testEvent.getId()));
                    assertThat(resp.get("idx"), is(testEvent.getIdx()));
                    assertThat(resp.get("name"), is(testEvent.getName()));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> debugMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger).debug(debugMsg.capture());
        assertThat(debugMsg.getValue(), startsWith("*** Enter handleEvent|"));
    }

    @Test
    public void testCancel() {
        PolyglotSource source = createCachedSource("async-cancel.js");
        PolyglotExecutor executor = createExecutor();

        SimpleTestEvent testEvent = new SimpleTestEvent(1, "testCancel");
        TestContext testContext = new TestContext(logger, context, testEvent);

        var cancelContextFuture = Executors.newSingleThreadScheduledExecutor().scheduleAtFixedRate(() -> {
            if (testContext.didGetMap.get()) {
                context.close(true);
            }
        }, 50, 50, TimeUnit.MILLISECONDS);

        AtomicReference<CancellationToken> tokenRef = new AtomicReference<>();
        executor.execute(context, source, logger, 0, FUNC, testContext, testEvent)
                .doOnError(Throwable::printStackTrace)
                .doOnEvent((ign, ex) -> tokenRef.set(CancellationTokenSource.getToken()))
                .test()
                .awaitCount(1)
                .assertError(PolyglotException.class);
        cancelContextFuture.cancel(true);

        CancellationToken token = tokenRef.get();
        assertThat(token, is(notNullValue()));
        assertThat(token.isCancelled(), is(true));
        CompletableFuture<?> future = (CompletableFuture<?>) Whitebox.getInternalState(token, "future");
        assertThat(future.isCompletedExceptionally(), is(true));
        try {
            future.join();
            fail("future.join() should have thrown exception");
        } catch (CompletionException cex) {
            Throwable cause = cex.getCause();
            assertThat(cause, is(instanceOf(PolyglotException.class)));
            assertThat(cause.getMessage(), containsString("Context execution was cancelled"));
        }

        ArgumentCaptor<String> errMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> errEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).error(errMsg.capture(), errEx.capture());
        assertThat(errMsg.getValue(), is("Failed to resolve/reject JavaScript Promise"));
        assertThat(errEx.getValue(), is(instanceOf(PolyglotException.class)));
    }

    private void testAsyncSuccess(String filename) {
        PolyglotSource source = createCachedSource(filename);
        PolyglotExecutor executor = createExecutor();

        SimpleTestEvent testEvent = new SimpleTestEvent(1, filename);
        TestContext testContext = new TestContext(logger, context, testEvent);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    assertThat(resp.get("id"), is(testEvent.getId()));
                    assertThat(resp.get("idx"), is(testEvent.getIdx()));
                    assertThat(resp.get("name"), is(testEvent.getName()));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<String> debugMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(2)).debug(debugMsg.capture());
        List<String> logs = debugMsg.getAllValues();
        assertThat(logs.get(0), is("*** Enter handleEvent"));
        assertThat(logs.get(1), is("*** doWork THEN"));
    }

    @SuppressWarnings("ConstantConditions")
    private void testAsyncFailure(String filename) {
        PolyglotSource source = createCachedSource(filename);
        PolyglotExecutor executor = createExecutor();

        Class<? extends Throwable> exClass = BadRequestException.class;
        String message = "Expected from " + filename;
        TestContext testContext = new TestContext(logger, context, exClass, message);
        executor.execute(context, source, logger, 0, FUNC, testContext)
                .doOnError(ex -> {
                    System.err.println("\n===== ERROR ====");
                    ex.printStackTrace();
                })
                .test()
                .awaitCount(1)
                .assertError(ex -> {
                    assertThat(ex, is(instanceOf(exClass)));
                    assertThat(ex.getMessage(), is(message));

                    String stack = ExceptionUtils.getStackTrace(ex);
                    assertTrue(stack.contains(FUNC));
                    assertTrue(stack.contains(filename));
                    return true;
                });

        ArgumentCaptor<String> debugMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(5)).debug(debugMsg.capture());
        List<String> logs = debugMsg.getAllValues();
        assertThat(logs.get(0), is("*** Enter handleEvent"));
        assertThat(logs.get(2), is("*** err instanceof Error? true"));
        assertThat(logs.get(3), is("*** err instanceof BadRequestError? " + exClass.equals(BadRequestException.class)));
        assertThat(logs.get(4), is("*** err instanceof NotFoundError? " + exClass.equals(NotFoundException.class)));

        String name = exClass.getSimpleName();
        String expected = String.format("*** doWork CATCH name='%s' message='%s' stack='%s",
                name, message, name + ": " + message);
        assertThat(logs.get(1), startsWith(expected));
    }

    private void testError(String test, String expectedMessage) {
        testError(test, expectedMessage, BadRequestException.class);
    }

    private void testError(String test, String expectedMessage, Class<? extends Throwable> expectedExceptionClass) {
        String filename = "throws.js";
        PolyglotSource source = createCachedSource(filename);
        PolyglotExecutor executor = createExecutor();

        ErrorTestEvent testEvent = new ErrorTestEvent(test);
        TestContext testContext = new TestContext(logger);
        executor.execute(context, source, logger, 0, FUNC, testContext, testEvent)
                .doOnError(ex -> {
                    System.err.println("===== ERROR ====\n");
                    ex.printStackTrace();
                })
                .test()
                .awaitCount(1)
                .assertError(ex -> {
                    assertThat(ex, is(instanceOf(expectedExceptionClass)));
                    assertThat(ex.getMessage(), is(expectedMessage));

                    StackTraceElement[] stackTrace = ex.getStackTrace();
                    assertThat(stackTrace[0].getFileName(), is(filename));
                    assertThat(stackTrace[0].getMethodName(), is(FUNC));
                    return true;
                });
    }

    @PolyglotHostObject
    public static class TestContext {

        private final ContextLogger logger;
        private final PolyglotContext context;
        private final SimpleTestEvent workResult;
        private final Class<? extends Throwable> exceptionClass;
        private final String exceptionText;
        public AtomicBoolean didGetMap = new AtomicBoolean(false);

        TestContext(ContextLogger logger) {
            this(logger, null, null, null, null);
        }

        TestContext(ContextLogger logger, PolyglotContext context, SimpleTestEvent workResult) {
            this(logger, context, workResult, null, null);
        }

        TestContext(ContextLogger logger,
                    PolyglotContext context,
                    Class<? extends Throwable> exceptionClass,
                    String exceptionText) {
            this(logger, context, null, exceptionClass, exceptionText);
        }

        TestContext(ContextLogger logger,
                    PolyglotContext context,
                    SimpleTestEvent workResult,
                    Class<? extends Throwable> exceptionClass,
                    String exceptionText) {
            this.logger = new ContextLoggerJs(logger);
            this.context = context;
            this.workResult = workResult;
            this.exceptionClass = exceptionClass;
            this.exceptionText = exceptionText;
        }

        @HostAccess.Export
        public void log(String message) {
            logger.debug(message);
        }

        @SuppressWarnings("unused")
        @HostAccess.Export
        public Value doWork() {
            Single<SimpleTestEvent> work = Try.ofNullable(workResult)
                    .recoverWith(ex -> Try.success(exceptionClass)
                            .mapTry(clazz -> {
                                if (clazz != null) {
                                    throw clazz.getDeclaredConstructor(String.class).newInstance(exceptionText);
                                }
                                return workResult;
                            }))
                    .toSingle();

            return context.getInterop().toAsyncObject(work.delay(500, TimeUnit.MILLISECONDS));
        }

        @HostAccess.Export
        public Map<String, String> getMap() {
            didGetMap.set(true);
            return Map.of("key", "value");
        }

        @HostAccess.Export
        public Value sleep(long ms) {
            Completable work = Completable.complete()
                    .delay(ms, TimeUnit.MILLISECONDS)
                    .observeOn(Schedulers.io());
            return context.getInterop().toAsyncEmpty(work);
        }
    }

    @PolyglotHostObject
    public static class TestContextMultiResults {

        private final ContextLogger logger;
        private final PolyglotContext context;
        private final SimpleTestEvent result1;
        private final SimpleTestEvent result2;
        private final SimpleTestEvent result3;

        TestContextMultiResults(ContextLogger logger,
                                PolyglotContext context,
                                SimpleTestEvent result1,
                                SimpleTestEvent result2,
                                SimpleTestEvent result3) {
            this.logger = logger;
            this.context = context;
            this.result1 = result1;
            this.result2 = result2;
            this.result3 = result3;
        }

        @HostAccess.Export
        public void log(String message) {
            logger.debug(message);
        }

        @SuppressWarnings("unused")
        @HostAccess.Export
        public Value doWork1() {
            return doWork(result1);
        }

        @SuppressWarnings("unused")
        @HostAccess.Export
        public Value doWork2() {
            return doWork(result2);
        }

        @SuppressWarnings("unused")
        @HostAccess.Export
        public Value doWork3() {
            return doWork(result3);
        }

        private Value doWork(SimpleTestEvent result) {
            Single<SimpleTestEvent> work = Single.just(result)
                    .delay(result.idx * 10L, TimeUnit.MILLISECONDS)
                    .doOnSuccess(res -> logger.info("DONE " + res.getName()));

            return context.getInterop().toAsyncObject(work);
        }
    }

    public static class SimpleTestEvent {
        private final int idx;
        private final String id;
        private final String name;

        SimpleTestEvent(int idx, String name) {
            this.id = uuid();
            this.idx = idx;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public int getIdx() {
            return idx;
        }

        public String getName() {
            return name;
        }
    }

    public static class ErrorTestEvent {
        private final String test;

        public ErrorTestEvent(String test) {
            this.test = test;
        }

        public String getTest() {
            return test;
        }
    }

    private static class CancellationTokenMonitor {
        private final String stackTrace;

        CancellationTokenMonitor(CancellationToken token) {
            this.stackTrace = ExceptionUtils.getStackTrace(new Exception(token.toString()));
        }
    }
}
