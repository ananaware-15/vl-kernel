package com.tracelink.dnp.sdk.handlers.events.js;

import com.google.common.collect.Lists;
import com.google.common.reflect.TypeToken;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.models.js.EventHandler;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.jackson.JacksonCodec;
import org.apache.commons.lang3.StringUtils;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.function.Function;

class JsEventHandlerEntity<T extends TLObject, V extends TLObject> extends JsEntity {
    private static final long EVENT_HANDLER_TIMEOUT = 45000;
    private static final String HANDLER_FUNC = "handleEvent";
    private static final String PRE_REG_FUNC = "preRegister";
    private static final String PRE_DEST_FUNC = "preDestroy";
    private static final List<String> DEFAULT_FUNC_EXPORTS = Lists.newArrayList(HANDLER_FUNC);

    private final String loggerName;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;
    private final TLHandler annotationData;

    /**
     * @param handlerInfo the info of the java script handler.
     */
    public JsEventHandlerEntity(ModuleContext moduleContext,
                                EventHandler handlerInfo,
                                Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()),
                DEFAULT_FUNC_EXPORTS);

        this.name = createName(handlerInfo);
        this.loggerName = createLoggerName(handlerInfo);
        this.poolSupplier = poolSupplier;
        this.annotationData = new TLHandler() {
            @Override
            public Class<? extends Annotation> annotationType() {
                return TLHandler.class;
            }

            @Override
            public String input() {
                return handlerInfo.getInput();
            }

            @Override
            public boolean disableTranslation() {
                return handlerInfo.isDisableTranslation();
            }

            @Override
            public String output() {
                return handlerInfo.getOutput();
            }

            @Override
            public String[] publish() {
                return new String[0];
            }

            @Override
            public String[] uses() {
                return new String[0];
            }

            @Override
            public String[] policies() {
                return new String[0];
            }

            @Override
            public String[] enforcementPoints() {
                return handlerInfo.getEnforcementPoints();
            }
        };
    }

    String getLoggerName() {
        return loggerName;
    }

    Try<TLHandler> getAnnotationData() {
        return Try.success(this.annotationData);
    }

    public Completable preRegister(DnpContextJs dnpContextJs) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, dnpContextJs, PRE_REG_FUNC, dnpContextJs))
                .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    public Completable preDestroy(DnpContextJs dnpContextJs) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool, dnpContextJs, PRE_DEST_FUNC, dnpContextJs))
                .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    public Single<V> processEvent(DnpContextJs dnpContextJs, T request) {
        return Single.just(name)
                .map(poolSupplier::apply)
                .flatMap(pool -> asyncExecute(pool,
                        dnpContextJs,
                        EVENT_HANDLER_TIMEOUT,
                        HANDLER_FUNC,
                        dnpContextJs,
                        request)
                        .map(val -> JacksonCodec.decodeValue(val, getResponseType())));
    }

    private Single<String> ignoreUnsupportedOperationException(Throwable throwable) {
        return throwable instanceof UnsupportedOperationException ? Single.just("") : Single.error(throwable);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    TypeReferenceWrapper<T> getRequestType() {
        TypeToken clazzToken = TypeToken.of(this.getClass());
        return new TypeReferenceWrapper<>(clazzToken.resolveType(JsEventHandlerEntity.class.getTypeParameters()[0]));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    TypeReferenceWrapper<V> getResponseType() {
        TypeToken clazzToken = TypeToken.of(this.getClass());
        return new TypeReferenceWrapper<>(clazzToken.resolveType(JsEventHandlerEntity.class.getTypeParameters()[1]));
    }

    private static String createName(EventHandler handlerInfo) {
        String[] parts = handlerInfo.getHandler().split("/");
        return parts[parts.length - 1].replace(".js", "");
    }

    private static String createLoggerName(EventHandler handlerInfo) {
        String handler = handlerInfo.getHandler().startsWith("/")
                ? handlerInfo.getHandler().substring(1)
                : handlerInfo.getHandler();

        List<String> parts = Lists.newArrayList(handler.split("/"));
        parts.add(0, "js");
        parts.set(parts.size() - 1, createName(handlerInfo));
        return String.join(".", parts);
    }
}
