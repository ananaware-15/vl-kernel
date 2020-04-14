package com.tracelink.dnp.sdk.handlers.events;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.concurrent.ExecutorService;

import static java.util.Objects.nonNull;

@SuppressWarnings("UnstableApiUsage")
public class DnpEventProcessor<T extends TLObject, V extends TLObject>
        extends DnpBaseEventProcessor<T, V> {

    private DnpEventHandler<T, V> handler;

    DnpEventProcessor(Vertx vertx,
                      ExecutorService threadPool,
                      JsonObject moduleConfig,
                      String licensePlate,
                      String prefix,
                      DnpEventHandler<T, V> handler) {
        super(vertx, threadPool, moduleConfig, licensePlate, prefix);

        this.handler = handler;
        this.requestClass = new TypeReferenceWrapper<>(handler.getRequestType());
        this.responseClass = new TypeReferenceWrapper<>(handler.getResponseType());
    }

    public static DnpEventProcessorBuilder builder() {
        return new DnpEventProcessorBuilder();
    }

    /**
     * Register events with the event bus.
     *
     * @return Completable
     */
    @Override
    public Completable register() {
        return createRegUnregLogger("preRegister")
                .flatMap(this::createRegUnregContext)
                .flatMap(handler::preRegister)
                .toMaybe().ignoreElement().andThen(super.baseRegister());
    }

    /**
     * Unregister with the event bus.
     *
     * @return Completable
     */
    @Override
    public Completable unregister() {
        return createRegUnregLogger("preDestroy")
                .flatMap(this::createRegUnregContext)
                .flatMap(handler::preDestroy)
                .toMaybe().ignoreElement().andThen(super.baseUnregister());
    }

    @Override
    protected String getLoggerName() {
        return nonNull(handler) ? handler.getClass().getSimpleName() : null;
    }

    @Override
    protected Try<TLHandler> getAnnotationInformation(AnnotationProcessor processor) {
        return processor.getAnnotation(handler.getClass(), TLHandler.class);
    }

    @Override
    protected TLContext buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger) {
        return DnpContextImpl.builder()
                .withVertx(vertx)
                .withConfig(moduleConfig)
                .withLogger(logger)
                .withEventHeaders(headers)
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
                .onFailure(ex ->
                        context.log().error("DnpEventProcessor failed to convert TLContext to DnpContext", ex));
    }

    private DnpIntermediateRequest<V> handleNonRxEvent(DnpIntermediateRequest<String> input,
                                                       T request,
                                                       String topic) {
        return verifyPolicy(input)
                .filter(val -> val)
                .switchIfEmpty(Single.error(new AccessDeniedException("Unauthorized to execute the action")))
                .flatMap(x -> getContext(input.context())
                        .flatMap(ctx -> handler.processEvent(ctx, request))
                        .flatMap(resp -> buildRequest(input.event(), input.context(), resp))
                        .toSingle()
                        .onErrorResumeNext(ex -> Single.error(handleException(ex, input.event(), topic))))
                .blockingGet();
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input) {
        boolean handlerEnforcement = moduleConfig.getBoolean("enableHandlerEnforcement", false);

        if (handlerEnforcement) {
            String topic = input.context().headers().event().eventTopic();
            String policyName = topic.replace("-",".").replace(":",".");
            return getContext(input.context())
                    .mapTry(ctx -> ctx.policy().verify(policyName, ctx))
                    .onFailure(ex -> input.context().log().error("Policy validation could not be performed", ex))
                    .toSingle();
        } else {
            return Single.just(true);
        }
    }

    private Try<ContextLogger> createRegUnregLogger(String name) {
        return Try.of(() -> Utils.createLogger(vertx, "default", name,
                handler.getClass().getSimpleName(), handler.getClass(), defaultLogger.getLicensePlate()));
    }

    private Try<DnpContext> createRegUnregContext(ContextLogger logger) {
        return Try.of(() -> DnpContextImpl.builder().withEventHeaders(null).withLogger(logger)
                .withConfig(moduleConfig).withVertx(vertx).build());
    }
}
