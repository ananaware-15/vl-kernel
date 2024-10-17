package com.tracelink.dnp.sdk.handlers.events.js;

import com.google.common.collect.Lists;
import com.google.common.reflect.TypeToken;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.polyglot.ApplicationEntityProvider;
import com.tracelink.dnp.polyglot.config.GlobalPolyglotOptions;
import com.tracelink.dnp.polyglot.config.PolyglotOption;
import com.tracelink.dnp.polyglot.config.js.JavaScriptOptions;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifyUtils;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.featureflags.FeatureFlagClientImpl;
import com.tracelink.dnp.sdk.handlers.JavaScriptHandlerEntity;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.common.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.handlers.events.common.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.dnp.sdk.utils.PojoSchemaUtils.pascalCase;

public class DnpEventProcessorJs
        extends DnpBaseEventProcessor<GenericTLObject, GenericTLObject>
        implements TLEventProcessor, ApplicationEntityProvider {

    private static final long EVENT_HANDLER_TIMEOUT = 45000;
    private static final String HANDLER_FUNC = "handleEvent";
    private static final String PRE_REG_FUNC = "preRegister";
    private static final String PRE_DEST_FUNC = "preDestroy";
    private static final List<String> DEFAULT_EXPORTS = Lists.newArrayList(HANDLER_FUNC);

    private final ApplicationCoordinator coordinator;
    private final JavaScriptHandlerEntity<GenericTLObject> entity;

    /**
     * Construct DnpEventProcessorRx.
     *
     * @param builder - Builder
     */
    @SuppressWarnings("UnstableApiUsage")
    public DnpEventProcessorJs(DnpEventProcessorBuilder builder) {
        super(builder);
        var handlerInfo = builder.getJsHandlerInfo();
        var moduleContext = builder.getModuleContext();

        this.coordinator = builder.getApplicationCoordinator();
        this.entity = new JavaScriptHandlerEntity<>(moduleContext, handlerInfo, DEFAULT_EXPORTS, GenericTLObject.class);

        this.requestClass = new TypeReferenceWrapper<>(TypeToken.of(GenericTLObject.class));
        this.responseClass = new TypeReferenceWrapper<>(TypeToken.of(GenericTLObject.class));

        String moduleName = builder.getModuleContext().getModuleName();
        String className = StringUtils.joinWith(".",
                moduleName, "handlers", getHandlerClassNameFromTopic(handlerInfo.getInput()));
        setupMetrics(className);
    }

    @Override
    public ApplicationEntity<?> getApplicationEntity() {
        return entity;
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
                .flatMapCompletable(this::preRegister)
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
                .flatMapCompletable(this::preDestroy)
                .andThen(super.baseUnregister());
    }

    @Override
    protected String getLoggerName() {
        return entity.getLoggerName();
    }

    @Override
    protected Maybe<TLContext> buildContext(HeadersInternalRequestHeaderV2 headers, ContextLogger logger) {
        DnpContextBuilder dnpContextBuilder = DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.JS)
                .withConfig(moduleConfig)
                .withHeader(headers)
                .withLogger(logger)
                .withModuleContext(moduleContext)
                .withVertx(vertx)
                .withVaultKeyLoader(vaultKeyLoader)
                .withMemcachedClientDelegateMap(memcachedClientDelegateMap)
                .withPrefixLookupManager(prefixLookupManagerVertex)
                .withPolicyVerifier(policyVerifier)
                .withApplicationCoordinator(coordinator)
                .withHandlerDisableLinking(isHandlerDisableLinking());
        EventUtils eventUtils = new EventUtils(dnpContextBuilder);
        return dnpContextBuilder.withHeader(eventUtils.createHeaderV2(headers)).build()
                .doOnSuccess(this::setConfigurationOptionsByFeatureFlags);
    }

    @Override
    protected Single<DnpIntermediateRequest<GenericTLObject>> handleEvent(DnpIntermediateRequest<String> input,
                                                                          GenericTLObject request,
                                                                          String topic) {
        return verifyPolicy(input, request)
                .flatMap(x -> getContext(input.context()))
                .flatMap(ctx -> input.startTimer()
                        .flatMap(in -> processEvent(ctx, request))
                        .doOnEvent((ign, ex) -> input.recordTimer(handleEventTimer)))
                .flatMap(resp -> buildResponse(input, resp));
    }

    private Single<DnpContextJs> getContext(TLContext context) {
        return Try.ofNullable(context)
                .mapException(ex -> new IllegalArgumentException("Context cannot be null"))
                .mapTry(DnpContextJs.class::cast)
                .toSingle()
                .doOnError(ex -> context.log().error("Failed to convert TLContext to DnpContextJs", ex));
    }

    private Completable preRegister(DnpContextJs context) {
        return coordinator.executeEntity(entity, context, 0L, PRE_REG_FUNC, context)
                .onErrorResumeNext(DnpEventProcessorJs::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    private Completable preDestroy(DnpContextJs context) {
        return coordinator.executeEntity(entity, context, 0L, PRE_DEST_FUNC, context)
                .onErrorResumeNext(DnpEventProcessorJs::ignoreUnsupportedOperationException)
                .ignoreElement();
    }

    private Single<GenericTLObject> processEvent(DnpContextJs context, GenericTLObject request) {
        return coordinator.executeEntity(entity, context, EVENT_HANDLER_TIMEOUT,
                HANDLER_FUNC, context, request);
    }

    private Single<Boolean> verifyPolicy(DnpIntermediateRequest<String> input, GenericTLObject request) {
        JsonObject payload = JsonObject.mapFrom(request).orElse(new JsonObject());
        if (handlerEnforcement) {
            return getContext(input.context())
                    .flatMap(ctx -> ctx.policy().nativeClient()
                            .verify(PolicyVerifyUtils.normalizeForHandler(ctx.headers().event().eventTopic()),
                                    payload))
                    .doOnError(ex -> input.context().log().error("Policy verify failed ["
                            + input.context().headers().event().eventTopic() + "]", ex))
                    .flatMap(this::toForbiddenExceptionIfDenied);
        } else {
            return Single.just(true);
        }
    }

    private void setConfigurationOptionsByFeatureFlags(TLContext context) {
        DnpContextRx contextRx = ((DnpContextJs) context).contextRx();
        setConfigurationOptionsByFeatureFlag(contextRx, "TL_43227_SDK_FastJavaScriptDataAccess", false,
                JavaScriptOptions.InteropOptions.USE_FAST_TO_GUEST_OBJECT);
    }

    @SuppressWarnings("SameParameterValue")
    private void setConfigurationOptionsByFeatureFlag(DnpContextRx context,
                                                      String flag,
                                                      boolean defaultValue,
                                                      PolyglotOption option) {
        boolean check = FeatureToggleClient.check(flag, defaultValue, context);
        context.log().debug("{} feature flag enabled: {}", flag, check);
        GlobalPolyglotOptions.setOption(option, Boolean.toString(check));
    }

    private static String getHandlerClassNameFromTopic(String topic) {
        String[] pieces = topic.split(":");
        return pascalCase(new String[]{pieces[1], pieces[0], pieces[2]}).trim() + "Handler";
    }

    private static Single<GenericTLObject> ignoreUnsupportedOperationException(Throwable throwable) {
        return throwable instanceof UnsupportedOperationException
                ? Single.just(new GenericTLObject())
                : Single.error(throwable);
    }
}
