package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.common.metrics.MetricRegistry;
import com.tracelink.dnp.refcount.ReferenceCountedObjectFactory;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.tracelink.dnp.sdk.polyglot.PolyglotConfig.DEFAULT_EXEC_TIMEOUT;

public abstract class AbstractPolyglotExecutor implements PolyglotExecutor {

    protected static final String METRIC_PREFIX = "polyglot.executor.";

    protected final MetricRegistry metricRegistry;
    private final PolyglotConfig polyglotConfig;

    protected AbstractPolyglotExecutor(Language language, PolyglotExecutorBuilder builder) {
        this.metricRegistry = builder.getMetricRegistry();
        this.polyglotConfig = PolyglotConfig.builder().withLanguage(language).build();
    }

    /**
     * Get a context from the pool and use it to execute the given source.
     *
     * @param factory             - Factory used to create polyglot context to use for execution
     * @param dnpContext          - DNP context
     * @param source              - Source to execute
     * @param timeoutMs           - Execution timeout
     * @param forceReleaseContext - Forcibly release the polyglot context once execution completes
     * @param functionName        - Name of function to execute
     * @param functionArgs        - Function arguments
     * @return Execution result as a String
     */
    @Override
    public Single<String> execute(ReferenceCountedObjectFactory<? extends PolyglotContext> factory,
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
        return factory.createObject(logger).toSingle()
                .doOnSuccess(dnpContext::initialize)
                .flatMap(ctxRef -> execute(ctxRef.contents(), source, logger, timeout, functionName, functionArgs)
                        .doOnDispose(() -> ctxRef.forceRelease(true))
                        .doOnEvent((val, ex) -> {
                            if (forceReleaseContext || (ex instanceof TimeoutException)) {
                                ctxRef.forceRelease(ex instanceof TimeoutException);
                            } else {
                                ctxRef.release();
                            }
                        }))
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

        Object[] args = convertArgs(context, source, functionArgs);
        return Single.just(logger)
                .flatMap(log -> execute(context, source, functionName, args))
                .timeout(timeoutMs <= 0 ? DEFAULT_EXEC_TIMEOUT : timeoutMs, TimeUnit.MILLISECONDS)
                .doOnEvent((ign, ex) -> {
                    if (ex instanceof TimeoutException) {
                        context.interrupt();
                    }
                });
    }

    protected abstract Single<String> execute(PolyglotContext context,
                                              PolyglotSource source,
                                              String functionName,
                                              Object... functionArgs);

    private Object[] convertArgs(PolyglotContext context,
                                 PolyglotSource source,
                                 Object... functionArgs) {
        Timer.Sample sample = Timer.start();
        try {
            PolyglotInterop interop = context.getInterop();

            return Arrays.stream(functionArgs)
                    .map(obj -> convertArg(interop, obj))
                    .toArray();
        } finally {
            Map<String, String> tags = Map.of(
                    "source", source.getName(),
                    "language", source.getLanguage().name());
            Timer timer = metricRegistry.timer(METRIC_PREFIX + "convertArgs", tags);
            sample.stop(timer);
        }
    }

    private Object convertArg(PolyglotInterop interop, Object obj) {
        if (Objects.isNull(obj)) {
            return null;
        } else if (obj.getClass().isAnnotationPresent(PolyglotHostObject.class)) {
            return obj;
        } else {
            return interop.toGuestObject(obj);
        }
    }
}
