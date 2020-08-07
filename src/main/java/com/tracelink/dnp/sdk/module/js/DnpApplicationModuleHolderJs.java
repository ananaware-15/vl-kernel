package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.js.JsEntity;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import org.apache.commons.lang3.StringUtils;

import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;

public class DnpApplicationModuleHolderJs implements TLApplicationModuleHolder {
    private final String applicationModuleName;
    private final JsModule jsModule;
    private final GraalContextPool graalContextPool;

    /**
     * @param applicationModuleName the application name.
     * @param graalContextPool      the graal context pool.
     */
    public DnpApplicationModuleHolderJs(String applicationModuleName,
                                        GraalContextPool graalContextPool) {
        this(applicationModuleName,
                StringUtils.joinWith("/", JS_DIRECTORY, applicationModuleName, "module.js"),
                graalContextPool);
    }

    /**
     * @param applicationModuleName the application name.
     * @param sourceFileLocation    the java script source file location.
     * @param graalContextPool      the graal context pool.
     */
    public DnpApplicationModuleHolderJs(String applicationModuleName,
                                        String sourceFileLocation,
                                        GraalContextPool graalContextPool) {
        this.applicationModuleName = applicationModuleName;
        this.jsModule = new JsModule(sourceFileLocation);
        this.graalContextPool = graalContextPool;
    }

    private Try<DnpContextJs> getContext(TLContext context) {
        return Try.of(() -> (DnpContextJs) context)
                .onFailure(ex -> context.log()
                        .error("Failed to convert TLContext to " + DnpContextJs.class.getName(), ex));
    }

    public String getApplicationModuleName() {
        return applicationModuleName;
    }

    @Override
    public Completable onStart(TLContext context) {
        return getContext(context).andThen(jsModule::onStart).toMaybe().ignoreElement();
    }

    @Override
    public Completable onFinish(TLContext context) {
        return getContext(context).andThen(jsModule::onFinish).toMaybe().ignoreElement();
    }

    @Override
    public String toString() {
        return "Application Module: " + applicationModuleName;
    }

    private class JsModule extends JsEntity {

        /**
         * @param sourceCodeLocation the location of java script source code.
         */
        public JsModule(String sourceCodeLocation) {
            super(sourceCodeLocation);
        }

        public void onStart(DnpContextJs dnpContextJs) {
            execute(graalContextPool, dnpContextJs, "onStart", dnpContextJs);
        }

        public void onFinish(DnpContextJs dnpContextJs) {
            execute(graalContextPool, dnpContextJs, "onFinish", dnpContextJs);
        }
    }
}
