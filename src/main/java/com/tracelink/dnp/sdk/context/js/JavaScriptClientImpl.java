package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.js.JavaScriptClient;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.GraalContextPoolBuilder;
import com.tracelink.dnp.sdk.graal.GraalEngine;
import com.tracelink.dnp.sdk.graal.JsExecutor;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Objects;

public class JavaScriptClientImpl implements JavaScriptClient {
    private final GraalContextPool graalContextPool;

    /**
     * @param builder the DnpContextBuilder.
     */
    public JavaScriptClientImpl(DnpContextBuilder builder) {
        graalContextPool = GraalContextPool.builder()
                .withEngine(new GraalEngine(builder.getVertx(), builder.getLogger()))
                .withModuleContext(builder.getModuleContext())
                .build(GraalContextPoolBuilder.PoolType.BOTTOMLESS);
    }

    /**
     * Executes a java script function of the source code synchronously.
     * Note : The functionArguments elements must be in same order as the arguments of the functionName signature.
     *
     * @param sourceCode        the javaScript source code to be executed.
     * @param functionName      the java script function name to be executed.
     * @param functionArguments the java script args of the function to be executed.
     * @return returns a Try with JSON String value of the execution result.
     */
    @Override
    public Try<String> execute(String sourceCode, String functionName, Object... functionArguments) {
        DnpContextJs dnpContextJs = JsUtils.extractDnpContextJs(functionArguments);

        if (Objects.isNull(dnpContextJs)) {
            return JsExecutor.execute(JsUtils.toUncachedSource(sourceCode),
                    this.graalContextPool,
                    functionName,
                    functionArguments);
        } else {
            return JsExecutor.execute(JsUtils.toUncachedSource(sourceCode),
                    this.graalContextPool,
                    dnpContextJs,
                    functionName,
                    functionArguments);
        }
    }

//    @Override
//    public Try<String> execute(String sourceCode,
//                               DnpContextJs dnpContextJs,
//                               String functionName,
//                               Object... functionArgs) {
//        return JsExecutor.execute(JsUtils.toUncachedSource(sourceCode),
//                this.graalContextPool,
//                dnpContextJs,
//                functionName,
//                functionArgs);
//    }


}
