package com.tracelink.dnp.sdk.polyglot;

import com.google.common.base.Stopwatch;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFContextJs;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import hu.akarnokd.rxjava2.interop.SingleInterop;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import org.graalvm.polyglot.Value;

import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

public abstract class AbstractPolyglotExecutor implements PolyglotExecutor {

    protected static final String METRIC_PREFIX = "polyglot.executor.";

    protected final MetricRegistry metricRegistry;
    private final PolyglotConfig polyglotConfig;

    protected AbstractPolyglotExecutor(Language language, ModuleContext moduleContext) {
        this.metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        this.polyglotConfig = PolyglotConfig.builder().withLanguage(language).build();
    }

    /**
     * Get a context from the pool and use it to execute the given source.
     *
     * @param contextPool         - Pool of polyglot contexts to use for execution
     * @param dnpContext          - DNP context
     * @param source              - Source to execute
     * @param timeoutMs           - Execution timeout
     * @param forceReleaseContext - Forcibly release the polyglot context once execution completes
     * @param functionName        - Name of function to execute
     * @param functionArgs        - Function arguments
     * @return Execution result as a String
     */
    @Override
    public Single<String> execute(GenericReferencedObjectPool<? extends PolyglotContext> contextPool,
                                  DnpGuestContext dnpContext,
                                  PolyglotSource source,
                                  long timeoutMs,
                                  boolean forceReleaseContext,
                                  String functionName,
                                  Object... functionArgs) {
        long timeout = (timeoutMs <= 0)
                ? polyglotConfig.getExecuteTimeout(dnpContext.config())
                : timeoutMs;

        ContextLogger logger = dnpContext.log();
        logger.trace("PolyglotExecutor [{}:{}] (timeout {} ms)", source.getName(), functionName, timeout);
        Stopwatch stopwatch = Stopwatch.createStarted();
        return contextPool.borrowObject(logger).toSingle()
                .doOnSuccess(ign -> recordTime(stopwatch, "borrowObject"))
                .doOnSuccess(dnpContext::initialize)
                .doOnSuccess(ign -> recordTime(stopwatch, "dnpContextInitialize"))
                .flatMap(ctxRef -> execute(ctxRef.data(), source, logger, timeout, functionName, functionArgs)
                        .doOnSuccess(ign -> recordTime(stopwatch, "execute"))
                        .doOnDispose(() -> ctxRef.forceRelease(true))
                        .doOnEvent((val, ex) -> {
                            if (forceReleaseContext || (ex instanceof TimeoutException)) {
                                ctxRef.forceRelease(ex instanceof TimeoutException);
                            } else {
                                ctxRef.release();
                            }
                        }))
                .doOnSuccess(ign -> recordTime(stopwatch, "release"))
                .onErrorResumeNext(ex -> ex instanceof TimeoutException
                        ? Single.error(
                        new TimeoutException("Timeout executing " + source.getSimpleName() + ":" + functionName))
                        : Single.error(ex));
    }

    /**
     * Execute source via the context.
     *
     * @param context      - Polyglot context to use for execution
     * @param source       - Source to execute
     * @param logger       - Logger
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @return Execution result as a String
     */
    @Override
    public Single<String> execute(PolyglotContext context,
                                  PolyglotSource source,
                                  ContextLogger logger,
                                  long timeoutMs,
                                  String functionName,
                                  Object... functionArgs) {

        final CompletableFuture<String> future = new CompletableFuture<>();
        Object[] args = convertArgs(context, functionArgs);

        Disposable exec = Single.just(logger)
                .flatMap(log -> execute(future, context, source, functionName, args).toSingle())
                .subscribeOn(Schedulers.io())
                .subscribe(Functions.emptyConsumer(), future::completeExceptionally);

        Single<String> result = SingleInterop.fromFuture(future);
        if (timeoutMs > 0) {
            result = result.timeout(timeoutMs, TimeUnit.MILLISECONDS);
        }

        return result
                .doOnDispose(exec::dispose)
                .doOnEvent((ign, ex) -> exec.dispose());
    }

    protected abstract Try<Value> execute(CompletableFuture<String> future,
                                          PolyglotContext context,
                                          PolyglotSource source,
                                          String functionName,
                                          Object... functionArgs);

    private Object[] convertArgs(PolyglotContext context, Object... functionArgs) {
        Timer.Sample sample = Timer.start();
        try {
            PolyglotInterop interop = context.getInterop();

            return Arrays.stream(functionArgs)
                    .map(obj -> convertArg(interop, obj))
                    .toArray();
        } finally {
            Map<String, String> tags = Map.of("topic", "qa-jskerneltest:test-operationsJS:v1");
            Timer timer = metricRegistry.timer(METRIC_PREFIX + "convertArgs", tags);
            sample.stop(timer);
        }
    }

    private Object convertArg(PolyglotInterop interop, Object obj) {
        if (Objects.isNull(obj)) {
            return null;
        } else if (obj instanceof DnpContextJs || obj instanceof MPFContextJs) {
            return obj;
        } else if (obj.getClass().isAnnotationPresent(PolyglotHostObject.class)) {
            return obj;
        } else {
            return interop.toGuestObject(obj);
        }
    }

    private void recordTime(Stopwatch stopwatch, String metric) {
        Duration elapsed = stopwatch.stop().elapsed();
        Map<String, String> tags = Map.of("topic", "qa-jskerneltest:test-operationsJS:v1");
        metricRegistry.timer(METRIC_PREFIX + metric, tags).record(elapsed);
        stopwatch.reset().start();
        System.out.println(">>> SJK recordTime " + metric + ": " + elapsed.toMillis());
    }
}
