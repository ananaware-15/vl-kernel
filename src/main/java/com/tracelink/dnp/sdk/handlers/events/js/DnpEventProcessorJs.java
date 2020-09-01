package com.tracelink.dnp.sdk.handlers.events.js;

import com.google.common.reflect.TypeToken;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContextPool;
import com.tracelink.dnp.sdk.graal.JsEntity;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.CompletableSource;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.json.jackson.JacksonCodec;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.lang.annotation.Annotation;
import java.util.concurrent.ExecutorService;

import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessorJs<T extends TLObject, V extends TLObject>
        extends DnpBaseEventProcessor<T, V>
        implements TLEventProcessor {

    private final JsHandler<T, V> handler;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param vertx            - VertX instance
     * @param threadPool       - Executor thread pool
     * @param moduleConfig     - Module configuration
     * @param licensePlate     - License plate
     * @param prefix           - Prefix
     * @param vaultKeyLoader   - The secret vault key loader
     * @param moduleContext    - Module context
     * @param handlerInfo      - Event handlerInfo
     * @param graalContextPool - The common pool where to retrieve the graal context.
     */
    public DnpEventProcessorJs(Vertx vertx,
                               ExecutorService threadPool,
                               JsonObject moduleConfig,
                               String licensePlate,
                               String prefix,
                               VaultKeyLoader vaultKeyLoader,
                               ModuleContext moduleContext,
                               DnpJsYml.JsHandlerInfo handlerInfo,
                               GraalContextPool graalContextPool) {
        super(vertx, threadPool, moduleConfig, licensePlate, prefix, moduleContext, vaultKeyLoader);
        this.handler = (JsHandler<T, V>)
                new JsHandler<JsTLObject, JsTLObject>(moduleContext, handlerInfo, graalContextPool) {
                };

        this.requestClass = handler.getRequestType();
        this.responseClass = handler.getResponseType();

        this.processEventSuccess =
                DefaultMetricRegistry.instance().counter(handler.getClass(), "processEvent.success");
        this.processEventFailed =
                DefaultMetricRegistry.instance().counter(handler.getClass(), "processEvent.failed");
        this.processEventTimer =
                DefaultMetricRegistry.instance().timer(handler.getClass(), "processEvent");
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
                .buildJs();
    }

    @Override
    protected Single<DnpIntermediateRequest<V>> handleEvent(DnpIntermediateRequest<String> input,
                                                            T request,
                                                            String topic) {
        return verifyPolicy(input, request)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> getContext(input.context()))
                .flatMap(ctx -> processEventTimer.record(() -> handler.processEvent(ctx, request)))
                .flatMap(resp -> buildResponse(input.event(), input.context(), resp).toSingle())
                .onErrorResumeNext(ex -> handleException(input, ex, topic));
    }

    private Single<DnpContextJs> getContext(TLContext context) {
        return Single.fromCallable(() -> (DnpContextJs) context)
                .doOnError(ex -> context.log().error("Failed to convert TLContext to DnpContextJs", ex));
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input, T request) {
        boolean handlerEnforcement = moduleConfig.getBoolean("enableHandlerEnforcement", false);
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            String policyName = input.context().headers().event().appName().replace("-", ".");
            return getContext(input.context())
                    .flatMap(ctx -> ctx.policy().nativeClient().verify(policyName, payload))
                    .doOnError(ex ->
                            input.context().log().error("Policy verify failed [" + policyName + "]", ex));
        } else {
            return Single.just(true);
        }
    }

    private static class JsHandler<T extends TLObject, V extends TLObject> extends JsEntity {
        private final DnpJsYml.JsHandlerInfo handlerInfo;
        private final GraalContextPool graalContextPool;
        private final TLHandler annotationData;

        /**
         * @param handlerInfo the info of the java script handler.
         */
        public JsHandler(ModuleContext moduleContext,
                         DnpJsYml.JsHandlerInfo handlerInfo,
                         GraalContextPool graalContextPool) {
            super(StringUtils.joinWith("/", moduleContext.getDeployedAt(), handlerInfo.getHandler()));
            this.handlerInfo = handlerInfo;
            this.graalContextPool = graalContextPool;
            this.annotationData = new TLHandler() {
                @Override
                public Class<? extends Annotation> annotationType() {
                    return null;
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
            };
        }

        String getName() {
            return handlerInfo.getHandler();
        }

        Try<TLHandler> getAnnotationData() {
            return Try.success(this.annotationData);
        }

        public CompletableSource preRegister(DnpContextJs dnpContextJs) {
            return execute(graalContextPool, dnpContextJs, "preRegister", dnpContextJs)
                    .recoverWith(this::ignoreUnsupportedOperationException)
                    .toMaybe()
                    .ignoreElement();
        }

        public CompletableSource preDestroy(DnpContextJs dnpContextJs) {
            return execute(graalContextPool, dnpContextJs, "preDestroy", dnpContextJs)
                    .recoverWith(this::ignoreUnsupportedOperationException)
                    .toMaybe()
                    .ignoreElement();
        }

        public Single<V> processEvent(DnpContextJs dnpContextJs, T request) {
            return asyncExecute(graalContextPool,
                    dnpContextJs,
                    "handleEvent",
                    dnpContextJs,
                    JsUtils.wrapObjectForJavaScript(request))
                    .map(val -> JacksonCodec.decodeValue(val, getResponseType()));
        }

        private Try<String> ignoreUnsupportedOperationException(Throwable throwable) {
            return throwable instanceof UnsupportedOperationException ? Try.success(null) : Try.failure(throwable);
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
    }
}
