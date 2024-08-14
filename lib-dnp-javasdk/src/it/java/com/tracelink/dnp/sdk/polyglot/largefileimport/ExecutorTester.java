package com.tracelink.dnp.sdk.polyglot.largefileimport;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.polyglot.DnpGuestContext;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.refcount.ReferenceCountedObjectFactory;
import com.tracelink.dnp.refcount.pooled.PooledReferenceCountedObjectFactoryBuilder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.FILE_SYSTEM;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.LOGGER;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.MAIN_SOURCE_PATH;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.METRIC_REGISTRY;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.MODULE_CONTEXT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.VERTX;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.baseline;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Common.diff;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.FUNCTION_NAME;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.RUN_COUNT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.Constants.WARMUP_COUNT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.TestType.EXECUTOR_DIRECT;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.TestType.EXECUTOR_INTERNAL;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.TestType.EXECUTOR_POOL_FAKE;
import static com.tracelink.dnp.sdk.polyglot.largefileimport.TestType.EXECUTOR_POOL_REAL;

public class ExecutorTester implements LargeFileImportTester {

    private final Map<String, PolyglotEngine> engines = Maps.newConcurrentMap();
    private final TestType testType;

    ExecutorTester(TestType testType) {
        this.testType = testType;
    }

    @Override
    public String name() {
        return getClass().getSimpleName() + "_" + testType;
    }

    @Override
    public void run() {
        PolyglotExecutor executor = PolyglotExecutor.builder()
                .withLanguage(Language.JavaScript)
                .withMetricRegistry(METRIC_REGISTRY)
                .build();

        DnpGuestContext guestContext = new GuestContext(LOGGER);
        PolyglotSource polyglotSource = PolyglotSource.builder()
                .withLanguage(Language.JavaScript)
                .withPath(MAIN_SOURCE_PATH)
                .build();

        ReferenceCountedObjectFactory<PolyglotContext> contextPool;
        PolyglotEngine engine;
        switch (testType) {
            case EXECUTOR_POOL_REAL:
                contextPool = createRealPool();
                engine = null;
                break;
            case EXECUTOR_POOL_FAKE:
                contextPool = createFakePool();
                engine = null;
                break;
            default:
                contextPool = null;
                engine = createEngine();
        }

        baseline();
        for (int i = 0; i < WARMUP_COUNT; i++) {
            runTestExecutorIteration(executor, guestContext, polyglotSource, contextPool, engine);
        }
        diff();
        baseline();

        for (int i = 0; i < RUN_COUNT; i++) {
            runTestExecutorIteration(executor, guestContext, polyglotSource, contextPool, engine);
        }
        diff();
    }

    @SuppressWarnings("unchecked")
    private void runTestExecutorIteration(PolyglotExecutor executor,
                                          DnpGuestContext guestContext,
                                          PolyglotSource source,
                                          ReferenceCountedObjectFactory<? extends PolyglotContext> contextPool,
                                          PolyglotEngine engine) {
        int timeout = 30000;
        String result;
        if (testType == EXECUTOR_POOL_REAL || testType == EXECUTOR_POOL_FAKE) {
            result = executor.execute(contextPool, guestContext, source, timeout, false, FUNCTION_NAME, guestContext)
                    .blockingGet();
        } else if (testType == EXECUTOR_DIRECT) {
            try (PolyglotContext context = engine.newContext()) {
                result = executor.execute(context, source, LOGGER, timeout, FUNCTION_NAME, guestContext)
                        .blockingGet();
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
        } else if (testType == EXECUTOR_INTERNAL) {
            try (PolyglotContext context = engine.newContext()) {
                Method method = executor.getClass().getDeclaredMethod("execute",
                        PolyglotContext.class, PolyglotSource.class, String.class, Object[].class);
                method.setAccessible(true);

                Object[] args = { guestContext };
                result = ((Single<String>) method.invoke(executor, context, source, FUNCTION_NAME, args))
                        .blockingGet();
            } catch (Exception ex) {
                throw new RuntimeException(ex);
            }
        } else {
            throw new RuntimeException("Unknown test type " + testType);
        }

        assert result != null;
    }

    @SuppressWarnings("rawtypes")
    private ReferenceCountedObjectFactory<PolyglotContext> createRealPool() {
        GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
        poolConfig.setBlockWhenExhausted(true);
        poolConfig.setLifo(false);
        poolConfig.setFairness(true);
        poolConfig.setMinIdle(0);
        poolConfig.setMaxIdle(0);
        poolConfig.setMaxTotal(100);

        String name = "standard";
        PolyglotEngine polyglotEngine = engines.compute(name, (key, existing) -> {
            if (Objects.nonNull(existing)) {
                existing.close();
            }

            LOGGER.info("Creating engine for context pool [{}]", name);
            return createEngine();
        });

        return PooledReferenceCountedObjectFactoryBuilder.<PolyglotContext>builder()
                .withName(name)
                .withObjectFactory(polyglotEngine::newContext)
                .withMetricRegistry(new MetricRegistry())
                .withMaxTotal(100)
                .build();
    }

    private ReferenceCountedObjectFactory<PolyglotContext> createFakePool() {
        return new ContextObjectPool(createEngine());
    }

    private PolyglotEngine createEngine() {
        return PolyglotEngine.builder()
                .withLanguage(Language.JavaScript)
                .withLogger(LOGGER)
                .withFileSystem(FILE_SYSTEM)
                .withMetricRegistry(METRIC_REGISTRY)
                .withVertx(VERTX)
                .build();
    }

    private static class ContextObjectPool implements ReferenceCountedObjectFactory<PolyglotContext> {

        private final PolyglotEngine engine;

        ContextObjectPool(PolyglotEngine engine) {
            this.engine = engine;
        }

        @Override
        public String name() {
            return "standard";
        }

        @Override
        public Try<Void> preparePool() {
            return Try.success(null);
        }

        @Override
        public Try<ReferencedObject<PolyglotContext>> borrowObject() {
            return borrowObject(LOGGER);
        }

        @Override
        public Try<ReferencedObject<PolyglotContext>> borrowObject(ContextLogger logger) {
            PolyglotContext context = engine.newContext(logger);
            return Try.success(new ReferencedContext(context));
        }

        @Override
        public Map<String, Object> getStats() {
            return Map.of();
        }

        @Override
        public void close() {
        }
    }

    private static class ReferencedContext implements ReferencedObject<PolyglotContext> {

        private PolyglotContext context;

        ReferencedContext(PolyglotContext context) {
            this.context = context;
        }

        @Override
        public PolyglotContext data() {
            return context;
        }

        @Override
        public int retain() {
            return 0;
        }

        @Override
        public boolean release() {
            forceRelease(false);
            return true;
        }

        @Override
        public void forceRelease(boolean cancelIfExecuting) {
            context.close(cancelIfExecuting);
            context = null;
        }

        @Override
        public boolean isActive() {
            return context != null;
        }
    }
}
