package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.MaybeSource;
import io.reactivex.functions.Function;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static com.tracelink.dnp.sdk.utils.TitleBanner.logAlert;

@SuppressWarnings("rawtypes")
public class DnpContextBuilder {

    private final BuilderType builderType;
    private JsonObject config;
    private HeadersInternalRequestHeaderV2 header;
    private ContextLogger logger;
    private ModuleContext moduleContext;
    private VaultKeyLoader vaultKeyLoader;
    private Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    private Vertx vertx;
    private MPFContext mpfContext;
    private Message message = null;
    private java.util.function.Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;
    private RedisClient redisClient;
    private PrefixLookupManagerVertex prefixLookupManager;
    private PolicyVerifier policyVerifier;
    private ApplicationCoordinator applicationCoordinator;
    // Linking disablement at the handler is default to false (i.e. enabled)
    // This default also applies to any context built outside handler execution
    private boolean isHandlerDisableLinking;

    public enum BuilderType {
        RX,
        NON_RX,
        JS
    }

    /**
     * Construct a new builder for the given event processor.
     *
     * @param processor - Event processor
     * @return DnpContextBuilder
     */
    @SuppressWarnings("unused")
    public static DnpContextBuilder forProcessor(DnpEventProcessor processor) {
        return new DnpContextBuilder(BuilderType.NON_RX);
    }

    /**
     * Construct a new builder for the given event processor.
     *
     * @param processor - Event processor
     * @return DnpContextBuilder
     */
    @SuppressWarnings("unused")
    public static DnpContextBuilder forProcessor(DnpEventProcessorRx processor) {
        return new DnpContextBuilder(BuilderType.RX);
    }

    /**
     * Construct a new builder for the given event processor.
     *
     * @param processor - Event processor
     * @return DnpContextBuilder
     */
    public static DnpContextBuilder forProcessor(TLEventProcessor processor) {
        if (processor instanceof DnpEventProcessor) {
            return forProcessor((DnpEventProcessor) processor);
        } else if (processor instanceof DnpEventProcessorRx) {
            return forProcessor((DnpEventProcessorRx) processor);
        } else {
            throw new IllegalArgumentException("Invalid processor type: " + processor.getClass().getName());
        }
    }

    public static DnpContextBuilder ofType(BuilderType builderType) {
        return new DnpContextBuilder(builderType);
    }

    private DnpContextBuilder(BuilderType builderType) {
        this.builderType = builderType;
    }

    public JsonObject getConfig() {
        return config;
    }

    public DnpContextBuilder withConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    public HeadersInternalRequestHeaderV2 getHeader() {
        return header;
    }

    public DnpContextBuilder withHeader(HeadersInternalRequestHeaderV2 header) {
        this.header = header;
        return this;
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public DnpContextBuilder withLogger(ContextLogger logger) {
        this.logger = logger;
        return this;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public DnpContextBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public Vertx getVertx() {
        return vertx;
    }

    /**
     * Set Vertx instance.
     *
     * @param vertx - Vertx instance
     * @return Current builder, for chaining
     */
    public DnpContextBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        this.redisClient = RedisClientHolder.getInstance(vertx);
        return this;
    }

    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    public DnpContextBuilder withVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
        return this;
    }

    public Map<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClientDelegateMap() {
        return memcachedClientDelegateMap;
    }

    public DnpContextBuilder withMemcachedClientDelegateMap(
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap) {
        this.memcachedClientDelegateMap = memcachedClientDelegateMap;
        return this;
    }

    public MPFContext getMpfContext() {
        return mpfContext;
    }

    public DnpContextBuilder withMpfContext(MPFContext mpfContext) {
        this.mpfContext = mpfContext;
        return this;
    }

    public Message getMessage() {
        return message;
    }

    public void setMessage(Message message) {
        this.message = message;
    }

    public DnpContextBuilder withMessage(Message message) {
        this.message = message;
        return this;
    }

    public boolean hasMessage() {
        return message != null;
    }

    public DnpContextBuilder withJsContextPoolSupplier(
            java.util.function.Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.jsContextPoolSupplier = poolSupplier;
        return this;
    }

    public java.util.function.Function<String, GenericReferencedObjectPool<GraalContext>> getJsContextPoolSupplier() {
        return jsContextPoolSupplier;
    }

    public RedisClient getRedisClient() {
        return redisClient;
    }

    public PrefixLookupManagerVertex getPrefixLookupManager() {
        return prefixLookupManager;
    }

    public DnpContextBuilder withPrefixLookupManager(PrefixLookupManagerVertex prefixLookupManager) {
        this.prefixLookupManager = prefixLookupManager;
        return this;
    }

    public PolicyVerifier getPolicyVerifier() {
        return policyVerifier;
    }

    public DnpContextBuilder withPolicyVerifier(PolicyVerifier policyVerifier) {
        this.policyVerifier = policyVerifier;
        return this;
    }

    public ApplicationCoordinator getApplicationCoordinator() {
        return applicationCoordinator;
    }

    public void setApplicationCoordinator(ApplicationCoordinator coordinator) {
        this.applicationCoordinator = coordinator;
    }

    public DnpContextBuilder withApplicationCoordinator(ApplicationCoordinator coordinator) {
        this.applicationCoordinator = coordinator;
        return this;
    }

    public boolean isHandlerDisableLinking() {
        return isHandlerDisableLinking;
    }

    public void setHandlerDisableLinking(boolean isHandlerDisableLinking) {
        this.isHandlerDisableLinking = isHandlerDisableLinking;
    }

    public DnpContextBuilder withHandlerDisableLinking(boolean isHandlerDisableLinking) {
        this.isHandlerDisableLinking = isHandlerDisableLinking;
        return this;
    }

    /**
     * Builds the context based on the type of builder.
     *
     * @return Built TLContext object
     */
    public Maybe<TLContext> build() {
        Maybe<TLContext> builtContext;
        switch (builderType) {
            case RX:
                builtContext = buildRx();
                break;
            case NON_RX:
                builtContext = buildNonRx();
                break;
            case JS:
                builtContext = buildJs();
                break;
            default:
                throw new IllegalArgumentException("Invalid context type for building TLContext.");
        }
        return builtContext;
    }

    /**
     * Build a new DnpContextRx.
     *
     * @return Instance of DnpContextRx
     */
    public Maybe<TLContext> buildRx() {
        verify();
        return Maybe.fromCallable(Timer::start).flatMap(sample -> new DnpContextRxImpl(this, sample)
                .initialize(this)
                .map(TLContext.class::cast)
                .onErrorResumeNext((Function<? super Throwable, ? extends MaybeSource<? extends TLContext>>) ex ->
                        Maybe.error(new DnpContextInitializationException(BuilderType.RX, ex))));
    }

    /**
     * Build a new DnpContext.
     *
     * @return Instance of DnpContext
     */
    public Maybe<TLContext> buildNonRx() {
        verify();
        return new DnpContextImpl(this)
                .initialize(this)
                .map(TLContext.class::cast)
                .onErrorResumeNext((Function<? super Throwable, ? extends MaybeSource<? extends TLContext>>) ex ->
                        Maybe.error(new DnpContextInitializationException(BuilderType.NON_RX, ex)));
    }

    /**
     * Build a new DnpContextJs.
     *
     * @return Instance of DnpContextJs
     */
    public Maybe<TLContext> buildJs() {
        verify();
        return Maybe.fromCallable(Timer::start).flatMap(sample -> new DnpContextRxImpl(this, sample)
                .initialize(this)
                .map(ctx -> new DnpContextJs(ctx, moduleContext))
                .map(TLContext.class::cast)
                .onErrorResumeNext((Function<? super Throwable, ? extends MaybeSource<? extends TLContext>>) ex ->
                        Maybe.error(new DnpContextInitializationException(BuilderType.JS, ex))));
    }

    /**
     * Indicates whether some other object is "equal to" this one.
     *
     * @param other - The reference object with which to compare
     * @return {@code true} if this object is the same as the obj argument; {@code false} otherwise
     */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof DnpContextBuilder)) {
            return false;
        }

        DnpContextBuilder builder = (DnpContextBuilder) other;

        return new EqualsBuilder()
                .append(builderType, builder.builderType)
                .append(config, builder.config)
                .append(header, builder.header)
                .append(logger, builder.logger)
                .append(moduleContext, builder.moduleContext)
                .append(vaultKeyLoader, builder.vaultKeyLoader)
                .append(vertx, builder.vertx)
                .append(prefixLookupManager, builder.prefixLookupManager)
                .append(policyVerifier, builder.policyVerifier)
                .append(isHandlerDisableLinking, builder.isHandlerDisableLinking)
                .isEquals();
    }

    /**
     * Returns a hash code value for the object.
     *
     * @return A hash code value for this object
     */
    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(builderType)
                .append(config)
                .append(header)
                .append(logger)
                .append(moduleContext)
                .append(vaultKeyLoader)
                .append(vertx)
                .append(prefixLookupManager)
                .append(policyVerifier)
                .append(isHandlerDisableLinking)
                .toHashCode();
    }

    private void verify() {
        List<String> missing = Lists.newArrayList();

        // Common requires
        if (Objects.isNull(config)) {
            missing.add("config");
        }
        if (Objects.isNull(header)) {
            missing.add("header");
        }
        if (Objects.isNull(logger)) {
            missing.add("logger");
        }
        if (Objects.isNull(moduleContext)) {
            missing.add("moduleContext");
        }
        if (Objects.isNull(vaultKeyLoader)) {
            missing.add("vaultKeyLoader");
        }
        if (Objects.isNull(memcachedClientDelegateMap)) {
            missing.add("memcachedClientDelegateMap");
        }
        if (Objects.isNull(vertx)) {
            missing.add("vertx");
        }
        if (Objects.isNull(redisClient)) {
            missing.add("redisClient");
        }
        if (Objects.isNull(policyVerifier)) {
            missing.add("policyVerifier");
        }

        // Require prefix lookup manager if not running locally
        if (!PropertiesUtils.isLocal() && Objects.isNull(prefixLookupManager)) {
            missing.add("prefixLookupManager");
        }

        // Require JS context pool supplier for RX and JS contexts
        if ((builderType != BuilderType.NON_RX) && Objects.isNull(jsContextPoolSupplier)) {
            missing.add("jsContextPoolSupplier");
        }

        if (!missing.isEmpty()) {
            ContextLogger contextLogger = Optional.ofNullable(logger)
                    .orElse(DnpLoggerFactory.builder().createLogger(getClass()));

            Exception ex = new IllegalArgumentException("DNP Context Builder missing required: " + missing);

            Try.run(() -> {
                try (StringWriter stringWriter = new StringWriter()) {
                    try (PrintWriter printWriter = new PrintWriter(stringWriter)) {
                        ex.printStackTrace(printWriter);
                        printWriter.flush();

                        String message = "Creating possibly invalid DNP " + builderType + " context: " + stringWriter;
                        logAlert(contextLogger, message);
                    }
                }
            });
        }
    }
}
