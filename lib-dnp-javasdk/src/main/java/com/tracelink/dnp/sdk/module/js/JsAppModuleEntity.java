package com.tracelink.dnp.sdk.module.js;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.function.Function;

class JsAppModuleEntity extends JsEntity {

    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

    private static final String ON_START_FUNC = "onStart";
    private static final String ON_CONFIG_FUNC = "onConfigChange";
    private static final String ON_FINISH_FUNC = "onFinish";
    private static final String ON_HEALTH_CHECK_FUNC = "onHealthCheck";
    private static final List<String> DEFAULT_FUNC_EXPORTS =
            Lists.newArrayList(ON_START_FUNC, ON_CONFIG_FUNC, ON_FINISH_FUNC, ON_HEALTH_CHECK_FUNC);

    private final String loggerName;

    /**
     * Construct JsModule.
     *
     * @param moduleContext  - Module context
     * @param moduleFilename - Application module file name
     * @param poolSupplier   - Graal context pool supplier
     */
    public JsAppModuleEntity(ModuleContext moduleContext,
                             String moduleFilename,
                             Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        super(StringUtils.join(moduleContext.getDeployedAt(), "/", moduleFilename),
                DEFAULT_FUNC_EXPORTS);
        this.poolSupplier = poolSupplier;
        this.name = createName(moduleFilename);
        this.loggerName = createLoggerName(moduleFilename);
    }

    public String getLoggerName() {
        return loggerName;
    }

    public Completable onStart(DnpContextJs dnpContextJs) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, dnpContextJs, ON_START_FUNC, dnpContextJs))
                .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    public Completable onConfigChange(DnpContextJs dnpContextJs) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, dnpContextJs, ON_CONFIG_FUNC, dnpContextJs))
                .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    public Completable onFinish(DnpContextJs dnpContextJs) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, dnpContextJs, ON_FINISH_FUNC, dnpContextJs))
                .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    public Completable onHealthCheck(DnpContextJs dnpContextJs) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, dnpContextJs, ON_HEALTH_CHECK_FUNC, dnpContextJs))
                .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    private Single<String> ignoreUnsupportedOperationException(Throwable throwable) {
        return throwable instanceof UnsupportedOperationException ? Single.just("") : Single.error(throwable);
    }

    private static String createName(String moduleFilename) {
        return StringUtils.remove(moduleFilename, ".js");
    }

    private static String createLoggerName(String moduleFilename) {
        return "js." + createName(moduleFilename);
    }
}
