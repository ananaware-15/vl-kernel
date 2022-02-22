package com.tracelink.dnp.sdk.context.js.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.graal.ESModuleIO;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.graal.JsExecutor;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.graal.ESModuleIO.adaptSource;
import static com.tracelink.dnp.sdk.utils.JsUtils.CODE_NAME;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class JavaScriptClientRxImpl implements JavaScriptClientRx {
    private static final ConcurrentMap<String, CacheEnty> SOURCE_CACHE = Maps.newConcurrentMap();
    private final Function<String, GenericReferencedObjectPool<GraalContext>> contextPoolSupplier;
    private final ModuleContext moduleContext;
    private final DnpContextRx context;
    private final String cacheIdSuffix;

    /**
     * Construct JavaScriptClientRxImpl.
     *
     * @param builder - The DnpContextBuilder.
     * @param context - Owning context
     */
    public JavaScriptClientRxImpl(DnpContextBuilder builder, DnpContextRx context) {
        this.contextPoolSupplier = builder.getJsContextPoolSupplier();
        this.moduleContext = builder.getModuleContext();
        this.context = context;
        this.cacheIdSuffix = ":" + String.join(":",
                moduleContext.getAppversionId(),
                moduleContext.getManifestId(),
                moduleContext.getModuleName());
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
        var pool = contextPoolSupplier.apply(ContextPoolConductor.JAVASCRIPT_CLIENT_EXECUTE);
        return JsExecutor.asyncExecute(JsUtils.toUncachedSource(sourceCode, functionName),
                pool,
                true,
                parseResult.getLeft(),
                functionName,
                parseResult.getRight().toArray());
    }

    /**
     * Load the given source code into cache, allowing future executions to be more efficient.
     *
     * @param cacheId      - Cache ID; if provided an existing cache entry is overwritten, if null or empty a new
     *                     entry is created
     * @param sourceCode   - The JavaScript source code to be executed
     * @param functionName - The JavaScript function name to be executed
     * @return The cache ID
     */
    @Override
    public String loadSourceCode(String cacheId, String sourceCode, String functionName) {
        if (StringUtils.isEmpty(sourceCode)) {
            throw new IllegalArgumentException("sourceCode cannot be null or empty");
        }
        if (StringUtils.isEmpty(functionName)) {
            throw new IllegalArgumentException("functionName cannot be null or empty");
        }

        String id = StringUtils.defaultIfEmpty(cacheId, uuid());
        String key = id + cacheIdSuffix;

        SOURCE_CACHE.compute(key, (cid, existingEntry) -> {
            var code = adaptSource(sourceCode, Collections.singletonList(functionName))
                    .map(ESModuleIO.AdaptSourceResult::getCharacters)
                    .orElse("");

            GraalSource existingSource = Optional.ofNullable(existingEntry)
                    .map(CacheEnty::getSource)
                    .orElse(null);

            GraalSource newSource = GraalSource.builder()
                    .withName(CODE_NAME)
                    .withCharacters(code)
                    .withCached(true)
                    .withInternal(true)
                    .build(existingSource);

            CacheEnty cacheEnty = Optional.ofNullable(existingEntry).orElse(new CacheEnty());
            return cacheEnty.withFunctionName(functionName).withSource(newSource);
        });

        return id;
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

        if (StringUtils.isEmpty(cacheId)) {
            return Single.error(new IllegalArgumentException("cacheId cannot be null or empty"));
        }
        if (Objects.isNull(functionArguments)) {
            return Single.error(new IllegalArgumentException("functionArguments cannot be null"));
        }

        String key = cacheId + cacheIdSuffix;
        if (!SOURCE_CACHE.containsKey(key)) {
            return Single.error(new NoSuchElementException("cacheId not found"));
        }

        CacheEnty cacheEnty = SOURCE_CACHE.get(key);
        Pair<DnpContextJs, List<Object>> parseResult = parseFunctionArguments(functionArguments);
        var pool = contextPoolSupplier.apply(ContextPoolConductor.JAVASCRIPT_CLIENT_EXECUTE);
        return JsExecutor.asyncExecute(cacheEnty.getSource(),
                pool,
                true,
                parseResult.getLeft(),
                cacheEnty.getFunctionName(),
                parseResult.getRight().toArray());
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

    // For unit tests only
    static ConcurrentMap<String, CacheEnty> getSourceCache() {
        return SOURCE_CACHE;
    }

    // For unit tests only
    static void clearSourceCache() {
        SOURCE_CACHE.clear();
    }

    static class CacheEnty {
        private GraalSource source;
        private String functionName;

        public GraalSource getSource() {
            return source;
        }

        public CacheEnty withSource(GraalSource source) {
            this.source = source;
            return this;
        }

        public String getFunctionName() {
            return functionName;
        }

        public CacheEnty withFunctionName(String functionName) {
            this.functionName = functionName;
            return this;
        }
    }
}
