package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.api.context.js.rx.JavaScriptClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalContextPoolHub;
import com.tracelink.dnp.sdk.graal.JsExecutor;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.tuple.MutablePair;

import java.util.Arrays;
import java.util.Objects;

public class JavaScriptClientRxImpl implements JavaScriptClientRx {
    private final GraalContextPool graalContextPool;
    private final ModuleContext moduleContext;

    /**
     * @param builder the DnpContextBuilder.
     */
    public JavaScriptClientRxImpl(DnpContextBuilder builder) {
        graalContextPool = GraalContextPoolHub.getDefault(builder.getVertx(),
                builder.getLogger(),
                builder.getModuleContext(),
                GraalContextPoolBuilder.PoolType.BOTTOMLESS);
        moduleContext = builder.getModuleContext();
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

        MutablePair<DnpContextJs, Object> pair = new MutablePair<>();
        Object[] argsAsValues = Arrays.stream(functionArguments)
                .map(arg -> arg instanceof DnpContextRx
                            ? pair.left = new DnpContextJs((DnpContextRx) arg, moduleContext)
                            : JsUtils.wrapAnyObjectForJavaScript(arg))
                .toArray();

        if (Objects.isNull(pair.left)) {
            var logger = Utils.createLogger(
                    GlobalConstants.STARTUP_DATASPACE, "asyncExecute",
                    GlobalConstants.LOGGER_OWNER_ID, this.getClass(), RandomStringUtils.randomAlphanumeric(6),
                    moduleContext);
            return JsExecutor.asyncExecute(JsUtils.toUncachedSource(sourceCode, functionName),
                    this.graalContextPool,
                    logger,
                    moduleContext,
                    functionName,
                    argsAsValues);
        } else {
            return JsExecutor.asyncExecute(JsUtils.toUncachedSource(sourceCode, functionName),
                    this.graalContextPool,
                    moduleContext,
                    pair.left,
                    functionName,
                    argsAsValues);
        }
    }
}
