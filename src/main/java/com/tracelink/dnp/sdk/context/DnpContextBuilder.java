package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;

import io.reactivex.Maybe;
import io.reactivex.MaybeSource;
import io.reactivex.functions.Function;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

@SuppressWarnings("rawtypes")
public class DnpContextBuilder {

    private final BuilderType builderType;
    private JsonObject config;
    private HeadersInternalRequestHeaderV2 header;
    private ContextLogger logger;
    private ModuleContext moduleContext;
    private VaultKeyLoader vaultKeyLoader;
    private TLPolicyLoader policyLoader;
    private TLOpaClient opaClient;
    private Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    private Vertx vertx;
    private MPFContext mpfContext;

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

    /**
     * Make a copy of the builder.
     *
     * @return Builder copy
     */
    public DnpContextBuilder copy() {
        return new DnpContextBuilder(builderType)
                .withConfig(getConfig())
                .withHeader(getHeader())
                .withLogger(getLogger())
                .withModuleContext(getModuleContext())
                .withVertx(getVertx())
                .withOpaClient(getOpaClient())
                .withVaultKeyLoader(getVaultKeyLoader())
                .withPolicyLoader(getPolicyLoader())
                .withMemcachedClientDelegateMap(getMemcachedClientDelegateMap())
                .withMpfContext(getMpfContext());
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

    public DnpContextBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }
    
    public DnpContextBuilder withOpaClient(TLOpaClient opaClient) {
        this.opaClient = opaClient;
        return this;
    }

    public TLOpaClient getOpaClient() {
        return opaClient;
    }

    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    public DnpContextBuilder withVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
        return this;
    }

    public TLPolicyLoader getPolicyLoader() {
        return policyLoader;
    }

    public DnpContextBuilder withPolicyLoader(TLPolicyLoader policyLoader) {
        this.policyLoader = policyLoader;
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
        return new DnpContextRxImpl(this)
                .initialize(this)
                .map(TLContext.class::cast)
                .onErrorResumeNext((Function<? super Throwable, ? extends MaybeSource<? extends TLContext>>) ex ->
                        Maybe.error(new DnpContextInitializationException(BuilderType.RX, ex)));
    }

    /**
     * Build a new DnpContext.
     *
     * @return Instance of DnpContext
     */
    public Maybe<TLContext> buildNonRx() {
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
        return new DnpContextRxImpl(this)
                .initialize(this)
                .map(ctx -> new DnpContextJs(ctx, moduleContext))
                .map(TLContext.class::cast)
                .onErrorResumeNext((Function<? super Throwable, ? extends MaybeSource<? extends TLContext>>) ex ->
                        Maybe.error(new DnpContextInitializationException(BuilderType.JS, ex)));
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
                .append(policyLoader, builder.policyLoader)
                .append(opaClient, builder.opaClient)
                .append(vertx, builder.vertx)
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
                .append(policyLoader)
                .append(opaClient)
                .append(vertx)
                .toHashCode();
    }
}
