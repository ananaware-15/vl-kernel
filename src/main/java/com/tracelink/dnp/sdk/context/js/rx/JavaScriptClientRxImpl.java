package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsExecutor;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import io.reactivex.Single;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

public class JavaScriptClientRxImpl implements JavaScriptClientRx {
    private final Function<String, GenericReferencedObjectPool<GraalContext>> contextPoolSupplier;
    private final ModuleContext moduleContext;
    private final DnpContextRx context;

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

        if (Objects.isNull(sourceCode)) {
            return Single.error(new IllegalArgumentException("sourceCode cannot be null"));
        }

        if (Objects.isNull(functionName)) {
            return Single.error(new IllegalArgumentException("functionName cannot be null"));
        }

        if (Objects.isNull(functionArguments)) {
            return Single.error(new IllegalArgumentException("functionArguments cannot be null"));
        }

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

        var pool = contextPoolSupplier.apply(ContextPoolConductor.JAVASCRIPT_CLIENT_EXECUTE);
        return JsExecutor.asyncExecute(JsUtils.toUncachedSource(sourceCode, functionName),
                pool,
                true,
                dnpContextJs,
                functionName,
                args.toArray());
    }
}
