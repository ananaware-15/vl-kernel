package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessor<T extends TLObject, V extends TLObject>
        extends DnpBaseEventProcessor<T, V>
        implements TLEventProcessor {

    private final DnpEventHandler<T, V> handler;

    /**
     * Construct DnpEventProcessor.
     *
     * @param vertx         - VertX instance
     * @param threadPool    - Executor thread pool
     * @param moduleConfig  - Module configuration
     * @param licensePlate  - License plate
     * @param prefix        - Prefix
     * @param moduleContext - Module context
     * @param vaultKeyLoader - the secrets key loader
     * @param handler       - Event handler
     */
    public DnpEventProcessor(Vertx vertx,
                             ExecutorService threadPool,
                             JsonObject moduleConfig,
                             String licensePlate,
                             String prefix,
                             ModuleContext moduleContext,
                             VaultKeyLoader vaultKeyLoader,
                             DnpEventHandler<T, V> handler) {
        super(vertx, threadPool, moduleConfig, licensePlate, prefix, moduleContext, vaultKeyLoader);

        this.handler = handler;
        this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handler.getResponseType());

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
                .flatMap(handler::preRegister)
                .toMaybe().ignoreElement().andThen(super.baseRegister());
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
                .flatMap(handler::preDestroy)
                .toMaybe().ignoreElement().andThen(super.baseUnregister());
    }

    @Override
    protected String getLoggerName() {
        return nonNull(handler) ? handler.getClass().getSimpleName() : null;
    }

    @Override
    protected Try<TLHandler> getAnnotationInformation() {
        return AnnotationProcessor.getAnnotation(handler.getClass(), TLHandler.class);
    }

    @Override
    protected Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger) {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                .withConfig(moduleConfig)
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(vaultKeyLoader)
                .build();
    }

    @Override
    protected Single<DnpIntermediateRequest<V>> handleEvent(DnpIntermediateRequest<String> input,
                                                            T request,
                                                            String topic) {
        // TODO Fix Error Returned From Blocking Handler, When wrapped in RX-Utils they by default result in a
        //  completion error
        return RxUtils.rxBlocking(() -> handleNonRxEvent(input, request, topic), threadPool);
    }

    private Try<DnpContext> getContext(TLContext context) {
        return Try.of(() -> (DnpContext) context)
                .onFailure(ex -> context.log().error("Failed to convert TLContext to DnpContext", ex));
    }

    private DnpIntermediateRequest<V> handleNonRxEvent(DnpIntermediateRequest<String> input,
                                                       T request,
                                                       String topic) {
        return verifyPolicy(input, request)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> getContext(input.context())
                        .flatMap(ctx -> processEventTimer.record(() -> handler.processEvent(ctx, request)))
                        .flatMap(resp -> buildResponse(input.event(), input.context(), resp))
                        .toSingle())
                .blockingGet();
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input, T request) {
        boolean handlerEnforcement = moduleConfig.getBoolean("enableHandlerEnforcement", false);
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            String policyName = input.context().headers().event().appName().replace("-", ".");
            return getContext(input.context())
                    .flatMap(ctx -> ctx.policy().verify(policyName, payload))
                    .onFailure(ex ->
                            input.context().log().error("Policy verify failed [" + policyName + "]", ex))
                    .toSingle();
        } else {
            return Single.just(true);
        }
    }
}
