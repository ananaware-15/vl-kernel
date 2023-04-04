package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;

import java.util.function.Function;

import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessor<T extends TLObject, V extends TLObject>
        extends DnpBaseEventProcessor<T, V>
        implements TLEventProcessor {

    private final DnpEventHandler<T, V> handler;
    private final ApplicationCoordinator coordinator;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

    /**
     * Construct DnpEventProcessor.
     *
     * @param builder - Builder
     */
    public DnpEventProcessor(DnpEventProcessorBuilder builder) {
        super(builder);

        this.handler = builder.getEventHandler();
        this.coordinator = builder.getApplicationCoordinator();
        this.poolSupplier = builder.getJsContextPoolSupplier();
        this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handler.getResponseType());

        setupMetrics(this.handler.getClass().getName());
    }

    /**
     * Register with the event bus as a local consumer.
     *
     * @param context - TL Context
     * @return Completable
     */
    @Override
    public Completable localRegister(TLContext context) {
        return getContext(context)
                .flatMap(handler::preRegister).toCompletable()
                .andThen(Completable.defer(() -> baseRegister(true)));
    }

    /**
     * Register with the event bus.
     *
     * @param context - TL Context
     * @return Completable
     */
    @Override
    public Completable register(TLContext context) {
        // First unregister the local consumer, then register public consumer
        return baseUnregister().onErrorComplete()
                .andThen(Completable.defer(() -> baseRegister(false)));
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
        return nonNull(handler) ? handler.getClass().getName() : this.getClass().getName();
    }

    @Override
    protected Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger) {
        DnpContextBuilder dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX)
                .withConfig(moduleConfig)
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(vaultKeyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPolicyVerifier(policyVerifier)
                .withPrefixLookupManager(prefixLookupManagerVertex)
                .withApplicationCoordinator(coordinator)
                .withJsContextPoolSupplier(poolSupplier)
                .withHandlerDisableLinking(isHandlerDisableLinking());
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        return dnpContextBuilder.withHeader(eventUtils.createHeaderV2(headers)).build();
    }

    @Override
    protected Single<DnpIntermediateRequest<V>> handleEvent(DnpIntermediateRequest<String> input,
                                                            T request,
                                                            String topic) {

        return verifyPolicy(input, request)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new ForbiddenException("Unauthorized to execute the action")))
                .flatMap(x -> getContext(input.context()).toSingle())
                .flatMap(ctx -> input.startTimer()
                        .flatMap(in -> handler.processEvent(ctx, request).toSingle())
                        .doOnEvent((ign, ex) -> input.recordTimer(handleEventTimer)))
                .flatMap(resp -> buildResponse(input, resp));
    }

    private Try<DnpContext> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContext.class::cast)
                .onFailure(ex -> context.log().error("Failed to convert TLContext to DnpContext", ex));
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input, T request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            return getContext(input.context())
                    .flatMap(ctx -> ctx.policy().verify(
                            PolicyVerifyUtils.normalizeForHandler(ctx.headers().event().eventTopic()), payload))
                    .onFailure(ex -> input.context().log().error("Policy verify failed ["
                            + input.context().headers().event().eventTopic() + "]", ex))
                    .toSingle()
                    .flatMap(this::toForbiddenExceptionIfDenied);
        } else {
            return Single.just(true);
        }
    }
}
