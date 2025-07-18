package com.tracelink.dnp.sdk.handlers.events.rx;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.authzclient.opa.HandlerVerificationContext;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.handlers.events.proxy.DnpProxyEventProcessor;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessorRx<T extends TLObject, V extends TLObject>
        extends DnpBaseEventProcessor<T, V>
        implements TLEventProcessor {

    private final DnpEventHandlerRx<T, V> handler;
    private final ApplicationCoordinator coordinator;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param builder - Builder
     */
    public DnpEventProcessorRx(DnpEventProcessorBuilder builder) {
        this(builder, true);
    }

    protected DnpEventProcessorRx(DnpEventProcessorBuilder builder, boolean performMetricSetup) {
        super(builder);

        this.handler = builder.getEventHandlerRx();
        this.coordinator = builder.getApplicationCoordinator();
        this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handler.getResponseType());

        if (performMetricSetup) {
            setupMetrics(this.handler.getClass().getName());
        }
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
                .andThen(Completable.defer(this::baseRegister));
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
        return nonNull(handler) ? handler.getClass().getName() : this.getClass().getName();
    }

    @Override
    protected Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger) {
        DnpContextBuilder dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withConfig(moduleConfig)
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVaultKeyLoader(vaultKeyLoader)
                .withVertx(vertx)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPolicyVerifier(policyVerifier)
                .withPrefixLookupManager(prefixLookupManagerVertex)
                .withApplicationCoordinator(coordinator)
                .withHandlerDisableLinking(isHandlerDisableLinking());
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        return dnpContextBuilder.withHeader(eventUtils.createHeaderV2(headers)).build();
    }

    @Override
    protected Single<DnpIntermediateRequest<V>> handleEvent(DnpIntermediateRequest<String> input,
                                                            T request,
                                                            String topic) {
        return verifyPolicy(input, topic)
                .flatMap(x -> getContext(input.context()))
                .flatMap(ctx -> input.startTimer()
                        .flatMap(in -> handler.processEvent(ctx, request))
                        .doOnEvent((ign, ex) -> input.recordTimer(handleEventTimer)))
                .flatMap(resp -> buildResponse(input, resp));
    }

    private Single<DnpContextRx> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContextRx.class::cast)
                .toSingle()
                .doOnError(ex -> context.log().error("Failed to convert TLContext to DnpContextRx", ex));
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input, String topic) {
        if (handlerEnforcement) {
            return getContext(input.context())
                    .flatMap(ctx -> ctx.policy().verify(
                            PolicyVerifyUtils.normalizeForHandler(topic),
                            (this instanceof DnpProxyEventProcessor)
                                    ? null
                                    : new HandlerVerificationContext()
                                    .withEventHandlerName(topic)))
                    .doOnError(ex -> input.context().log().error("Policy verify failed ["
                            + topic + "]", ex))
                    .flatMap(this::toForbiddenExceptionIfDenied);
        } else {
            return Single.just(true);
        }
    }
}
