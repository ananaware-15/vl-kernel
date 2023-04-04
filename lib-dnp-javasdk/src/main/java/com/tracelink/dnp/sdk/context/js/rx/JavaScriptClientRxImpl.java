package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.graal.JsExecutor;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JavaScriptClientRxImpl implements JavaScriptClientRx {
    private final Function<String, GenericReferencedObjectPool<GraalContext>> contextPoolSupplier;
    private final ModuleContext moduleContext;
    private final ApplicationCoordinator coordinator;
    private final DnpContextRx context;
    private final JavaScriptClientSourceCache sourceCache;

    /**
     * Construct JavaScriptClientRxImpl.
     *
     * @param builder - The DnpContextBuilder.
     * @param context - Owning context
     */
    public JavaScriptClientRxImpl(DnpContextBuilder builder, DnpContextRx context) {
        this.contextPoolSupplier = builder.getJsContextPoolSupplier();
        this.moduleContext = builder.getModuleContext();
        this.coordinator = builder.getApplicationCoordinator();
        this.context = context;
        this.sourceCache = ModuleCollection.getItem(moduleContext, JavaScriptClientSourceCache.class);
    }

    /**
     * Executes a java script function of the source code asynchronously.
     * Note : The functionArguments elements must be in same order as the arguments of the functionName signature.
     *
     * @param sourceCode        the javaScript source code to be executed.
     * @param functionName      the java script function name to be executed.
     * @param functionArguments the java script args of the function to be executed.
     * @return returns a Single with JSON String value of the execution result.
     */
    @Override
    public Single<String> execute(String sourceCode, String functionName, Object... functionArguments) {
        return execute(0, TimeUnit.MILLISECONDS, sourceCode, functionName, functionArguments);
    }

    /**
     * Executes a JavaScript function of the source code asynchronously.  If a timeout occurs a
     * {@link java.util.concurrent.TimeoutException TimeoutException} is returned.
     * Note : The functionArguments elements must be in same order as the arguments of the functionName signature.
     *
     * @param timeout           - Total execution timeout value
     * @param unit              - Total execution timeout unit
     * @param sourceCode        - The JavaScript source code to be executed
     * @param functionName      - The JavaScript function name to be executed
     * @param functionArguments - The arguments to be passed to the function
     * @return A Single with JSON String value of the execution result
     */
    @Override
    public Single<String> execute(long timeout,
                                  TimeUnit unit,
                                  String sourceCode,
                                  String functionName,
                                  Object... functionArguments) {

        if (StringUtils.isEmpty(sourceCode)) {
            return Single.error(new IllegalArgumentException("sourceCode cannot be null or empty"));
        }
        if (StringUtils.isEmpty(functionName)) {
            return Single.error(new IllegalArgumentException("functionName cannot be null or empty"));
        }
        if (Objects.isNull(functionArguments)) {
            return Single.error(new IllegalArgumentException("functionArguments cannot be null"));
        }

        Pair<DnpContextJs, List<Object>> parseResult = parseFunctionArguments(functionArguments);
        DnpContextJs contextJs = parseResult.getLeft();
        Object[] args = parseResult.getRight().toArray();
        long timeoutMs = unit.toMillis(timeout);

        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            JavaScriptSnippetEntity entity = new JavaScriptSnippetEntity(sourceCode, functionName);
            return coordinator.executeEntity(entity,
                    contextJs,
                    timeoutMs,
                    functionName,
                    args);
        } else {
            var pool = contextPoolSupplier.apply(ContextPoolConductor.JAVASCRIPT_CLIENT_EXECUTE);
            return JsExecutor.asyncExecute(JsUtils.toUncachedSource(sourceCode, functionName),
                    pool,
                    true,
                    contextJs,
                    timeoutMs,
                    functionName,
                    args);
        }
    }

    /**
     * Load the given source code into cache, allowing future executions to be more efficient.
     *
     * @param cacheId      - Cache ID; if entry already exists it is overwritten
     * @param sourceCode   - The JavaScript source code to be executed
     * @param functionName - The JavaScript function name to be executed
     * @return The cache ID
     */
    @SuppressWarnings("unchecked")
    @Override
    public String cacheSourceCode(String cacheId, String sourceCode, String functionName) {
        if (StringUtils.isEmpty(cacheId)) {
            throw new IllegalArgumentException("cacheId cannot be null or empty");
        }
        if (StringUtils.isEmpty(sourceCode)) {
            throw new IllegalArgumentException("sourceCode cannot be null or empty");
        }
        if (StringUtils.isEmpty(functionName)) {
            throw new IllegalArgumentException("functionName cannot be null or empty");
        }

        context.log().debug("Caching source code ID [{}], function [{}]", cacheId, functionName);
        context.metric().counter(JavaScriptClientRx.class, "cacheSourceCode").increment();
        return sourceCache.cacheSourceCode(context, cacheId, sourceCode, functionName);
    }

    /**
     * Execute source code that has been previously cached.
     *
     * @param cacheId           - Cache ID
     * @param functionArguments - The arguments to be passed to the function
     * @return A Single with JSON String value of the execution result
     */
    @Override
    public Single<String> executeFromCache(String cacheId, Object... functionArguments) {
        return executeFromCache(0, TimeUnit.MILLISECONDS, cacheId, functionArguments);
    }

    /**
     * Execute source code that has been previously cached.  If a timeout occurs a
     * {@link java.util.concurrent.TimeoutException TimeoutException} is returned.
     * Note : The functionArguments elements must be in same order as the arguments of the functionName signature.
     *
     * @param timeout           - Total execution timeout value
     * @param unit              - Total execution timeout unit
     * @param cacheId           - Cache ID
     * @param functionArguments - The arguments to be passed to the function
     * @return A Single with JSON String value of the execution result
     */
    @SuppressWarnings("unchecked")
    @Override
    public Single<String> executeFromCache(long timeout,
                                           TimeUnit unit,
                                           String cacheId,
                                           Object... functionArguments) {
        if (StringUtils.isEmpty(cacheId)) {
            return Single.error(new IllegalArgumentException("cacheId cannot be null or empty"));
        }
        if (Objects.isNull(functionArguments)) {
            return Single.error(new IllegalArgumentException("functionArguments cannot be null"));
        }

        Pair<DnpContextJs, List<Object>> parseResult = parseFunctionArguments(functionArguments);
        DnpContextJs contextJs = parseResult.getLeft();
        Object[] args = parseResult.getRight().toArray();
        long timeoutMs = unit.toMillis(timeout);

        return Single.fromCallable(() -> sourceCache.getFromCache(cacheId))
                .doOnSuccess(entity -> context.log().debug("Executing cache ID [{}], function [{}]",
                        cacheId, entity.getFunctionName()))
                .doOnSuccess(ign -> context.metric().counter(JavaScriptClientRx.class, "executeFromCache").increment())
                .flatMap(entity -> {
                    if (entity instanceof JavaScriptSnippetEntity) {
                        return coordinator.executeEntity(entity,
                                contextJs,
                                timeoutMs,
                                entity.getFunctionName(),
                                args);
                    } else {
                        var pool = contextPoolSupplier.apply(ContextPoolConductor.JAVASCRIPT_CLIENT_EXECUTE);
                        return JsExecutor.asyncExecute((GraalSource) entity.buildSource(null),
                                pool,
                                true,
                                contextJs,
                                timeoutMs,
                                entity.getFunctionName(),
                                args);
                    }
                });
    }

    /**
     * Returns {@code true} if source code with the given cache ID has been cached.
     *
     * @param cacheId - Cache ID
     * @return {@code true} if source code with the given cache ID has been cached; {@code false} otherwise
     */
    @Override
    public boolean isCached(String cacheId) {
        return sourceCache.isCached(cacheId);
    }

    /**
     * Remove an item from the cache.
     *
     * @param cacheId - Cache ID
     */
    @Override
    public void removeFromCache(String cacheId) {
        sourceCache.removeFromCache(cacheId);
    }

    private Pair<DnpContextJs, List<Object>> parseFunctionArguments(Object... functionArguments) {
        List<Object> args = Arrays.stream(functionArguments)
                .map(arg -> arg instanceof DnpContextRx
                        ? new DnpContextJs((DnpContextRx) arg, moduleContext)
                        : arg)
                .collect(Collectors.toList());

        DnpContextJs dnpContextJs = args.stream()
                .filter(obj -> obj instanceof DnpContextJs)
                .map(DnpContextJs.class::cast)
                .findFirst()
                .orElse(new DnpContextJs(context, moduleContext));

        return Pair.of(dnpContextJs, args);
    }
}
