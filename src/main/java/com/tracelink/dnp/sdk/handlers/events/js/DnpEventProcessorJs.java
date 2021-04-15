package com.tracelink.dnp.sdk.handlers.events.js;

import com.google.common.collect.Lists;
import com.google.common.reflect.TypeToken;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.DnpApplicationVerticleDelegateJs;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyNameNormalizer;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.EventHandler;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.CompletableSource;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.jackson.JacksonCodec;
import org.apache.commons.lang3.StringUtils;

import java.lang.annotation.Annotation;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.utils.PojoSchemaUtils.pascalCase;
import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessorJs
        extends DnpBaseEventProcessor<GenericTLObject, GenericTLObject>
        implements TLEventProcessor {

    private final JsHandler<GenericTLObject, GenericTLObject> handler;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param builder - Builder
     */
    public DnpEventProcessorJs(DnpEventProcessorBuilder builder) {
        super(builder);
        var handlerInfo = builder.getJsHandlerInfo();
        var moduleContext = builder.getModuleContext();
        var poolSupplier = builder.getJsContextPoolSupplier();

        this.handler = new JsHandler<>(moduleContext, handlerInfo, poolSupplier) {
        };
        this.requestClass = handler.getRequestType();
        this.responseClass = handler.getResponseType();

        Optional.ofNullable(builder.getFileMonitor())
                .ifPresent(fm -> fm.notifyOnUpdate(handler.getSourceCodeLocation(), handler::reloadSourceFile));

        String moduleName = builder.getModuleContext().getModuleName()
                .replace("module-", "").replace("-", "");
        String dataTypeName = handlerInfo.getInput().split(":")[0];
        String className = StringUtils.joinWith(".",
                "com.tracelink", moduleName, "handlers", dataTypeName,
                getHandlerClassNameFromTopic(handlerInfo.getInput()));
        setupMetrics(className);
    }

    @Override
    protected Completable onConfigChange(Map<String, Object> configMap) {
        return super.onConfigChange(configMap)
                .andThen(Completable.fromAction(handler::reloadGraalContextPool));
    }

    /**
     * Register with the event bus.
     *
     * @param context - TL Context
     * @return Completable
     */
    @Override
    public Completable register(TLContext context) {
        return getContext(context)
                .flatMapCompletable(handler::preRegister)
                .andThen(super.baseRegister());
    }

    /**
     * Unregister from the event bus.
     *
     * @param context - TL Context
     * @return Completable
     */
    @Override
    public Completable unregister(TLContext context) {
        return getContext(context)
                .flatMapCompletable(handler::preDestroy)
                .andThen(super.baseUnregister());
    }

    @Override
    protected String getLoggerName() {
        return nonNull(handler) ? handler.getName() : null;
    }

    @Override
    protected Try<TLHandler> getAnnotationInformation() {
        return handler.getAnnotationData();
    }

    @Override
    protected Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
                .withConfig(moduleConfig)
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(vaultKeyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .buildJs();
    }

    @Override
    protected Single<DnpIntermediateRequest<GenericTLObject>> handleEvent(DnpIntermediateRequest<String> input,
                                                                          GenericTLObject request,
                                                                          String topic) {
        return verifyPolicy(input, request)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> getContext(input.context()))
                .flatMap(ctx -> input.startTimer()
                        .flatMap(in -> handler.processEvent(ctx, request))
                        .doFinally(() -> input.recordTimer(handleEventTimer)))
                .flatMap(resp -> buildResponse(input, resp).toSingle());
    }

    private Single<DnpContextJs> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContextJs.class::cast)
                .toSingle()
                .doOnError(ex -> context.log().error("Failed to convert TLContext to DnpContextJs", ex));
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input, GenericTLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            return getContext(input.context())
                    .flatMap(ctx -> ctx.policy().nativeClient()
                            .verify(PolicyNameNormalizer.normalizeForHandler(ctx.headers().event().eventTopic()),
                                    payload))
                    .doOnError(ex -> input.context().log().error("Policy verify failed ["
                            + input.context().headers().event().eventTopic() + "]", ex));
        } else {
            return Single.just(true);
        }
    }

    private static String getHandlerClassNameFromTopic(String topic) {
        String[] pieces = topic.split(":");
        return pascalCase(new String[]{pieces[1], pieces[0], pieces[2]}).trim() + "Handler";
    }

    private static class JsHandler<T extends TLObject, V extends TLObject> extends JsEntity {
        private final String name;
        private final Function<String, GraalContextPool> poolSupplier;
        private GraalContextPool graalContextPool;
        private final TLHandler annotationData;
        private static final String HANDLER_FUNC = "handleEvent";
        private static final String PRE_REG_FUNC = "preRegister";
        private static final String PRE_DEST_FUNC = "preDestroy";
        private static final List<String> DEFAULT_FUNC_EXPORTS =
                Lists.newArrayList(HANDLER_FUNC, PRE_REG_FUNC, PRE_DEST_FUNC);

        /**
         * @param handlerInfo the info of the java script handler.
         */
        public JsHandler(ModuleContext moduleContext,
                         EventHandler handlerInfo,
                         Function<String, GraalContextPool> poolSupplier) {
            super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()),
                    DEFAULT_FUNC_EXPORTS, moduleContext);
            this.name = createName(handlerInfo);
            this.poolSupplier = poolSupplier;
            this.graalContextPool = poolSupplier.apply(name);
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

        void reloadGraalContextPool() {
            graalContextPool = poolSupplier.apply(name);
        }

        String getName() {
            return name;
        }

        Try<TLHandler> getAnnotationData() {
            return Try.success(this.annotationData);
        }

        public CompletableSource preRegister(DnpContextJs dnpContextJs) {
            return asyncExecute(getContextPool(), dnpContextJs, PRE_REG_FUNC, dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .ignoreElement();
        }

        public CompletableSource preDestroy(DnpContextJs dnpContextJs) {
            return asyncExecute(getContextPool(), dnpContextJs, PRE_DEST_FUNC, dnpContextJs)
                    .onErrorResumeNext(this::ignoreUnsupportedOperationException)
                    .ignoreElement();
        }

        public Single<V> processEvent(DnpContextJs dnpContextJs, T request) {
            return asyncExecute(getContextPool(),
                    dnpContextJs,
                    HANDLER_FUNC,
                    dnpContextJs,
                    JsUtils.wrapObjectForJavaScript(request))
                    .map(val -> JacksonCodec.decodeValue(val, getResponseType()));
        }

        private GenericReferencedObjectPool<GraalContext> getContextPool() {
            return DnpApplicationVerticleDelegateJs.contextPoolConductor.getPoolForHandler(name);
        }

        private Single<String> ignoreUnsupportedOperationException(Throwable throwable) {
            return throwable instanceof UnsupportedOperationException ? Single.just("") : Single.error(throwable);
        }

        @SuppressWarnings({"rawtypes", "unchecked"})
        TypeReferenceWrapper<T> getRequestType() {
            TypeToken clazzToken = TypeToken.of(this.getClass());
            return new TypeReferenceWrapper<>(clazzToken.resolveType(JsHandler.class.getTypeParameters()[0]));
        }

        @SuppressWarnings({"rawtypes", "unchecked"})
        TypeReferenceWrapper<V> getResponseType() {
            TypeToken clazzToken = TypeToken.of(this.getClass());
            return new TypeReferenceWrapper<>(clazzToken.resolveType(JsHandler.class.getTypeParameters()[1]));
        }

        private static String createName(EventHandler handlerInfo) {
            String[] parts = handlerInfo.getHandler().split("/");
            return parts[parts.length - 1].replace(".js", "");
        }
    }
}
