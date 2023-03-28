package com.tracelink.dnp.sdk.handlers.events.common;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.DnpEventProcessorGeneric;
import com.tracelink.dnp.sdk.handlers.events.js.DnpEventProcessorJs;
import com.tracelink.dnp.sdk.handlers.events.proxy.DnpProxyEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.rx.DnpEventProcessorRx;
import com.tracelink.dnp.sdk.models.moduledef.EventHandler;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static java.util.Objects.isNull;

@SuppressWarnings("rawtypes")
public class DnpEventProcessorBuilder {

    private Vertx vertx;
    private JsonObject config;
    private String licensePlate;
    private DnpEventHandler eventHandler;
    private DnpEventHandlerRx eventHandlerRx;
    private EventHandler jsHandlerInfo;
    private Function<String, GenericReferencedObjectPool<GraalContext>> jsContextPoolSupplier;
    private ModuleContext moduleContext;
    private VaultKeyLoader vaultKeyLoader;
    private Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap;
    private String prefix;
    private PolicyVerifier policyVerifier;
    private PrefixLookupManagerVertex prefixLookupManagerVertex;
    private ScanRecord scanRecord;
    private ApplicationCoordinator applicationCoordinator;

    /**
     * Construct a new builder for the given event handler.
     *
     * @param eventHandler - Event handler
     * @return DnpEventProcessorBuilder
     */
    public static DnpEventProcessorBuilder forHandler(DnpEventHandler eventHandler) {
        return new DnpEventProcessorBuilder().withEventHandler(eventHandler);
    }

    /**
     * Construct a new builder for the given event handler.
     *
     * @param eventHandler - Event handler
     * @return DnpEventProcessorBuilder
     */
    public static DnpEventProcessorBuilder forHandler(DnpEventHandlerRx eventHandler) {
        return new DnpEventProcessorBuilder().withEventHandler(eventHandler);
    }

    /**
     * Construct a new builder for the given event handler.
     *
     * @param eventHandler - Event handler of unknown type
     * @return DnpEventProcessorBuilder
     */
    public static DnpEventProcessorBuilder forHandler(Object eventHandler) {
        if (eventHandler instanceof DnpEventHandler) {
            return forHandler((DnpEventHandler) eventHandler);
        } else if (eventHandler instanceof DnpEventHandlerRx) {
            return forHandler((DnpEventHandlerRx) eventHandler);
        } else {
            throw new IllegalArgumentException("Invalid handler type: " + eventHandler.getClass().getName());
        }
    }

    public DnpEventProcessorBuilder withVertx(Vertx vertx) {
        this.vertx = vertx;
        return this;
    }

    public DnpEventProcessorBuilder withModuleConfig(JsonObject config) {
        this.config = config;
        return this;
    }

    public DnpEventProcessorBuilder withLicensePlate(String licensePlate) {
        this.licensePlate = licensePlate;
        return this;
    }

    public DnpEventProcessorBuilder withEventHandler(DnpEventHandler eventHandler) {
        this.eventHandler = eventHandler;
        return this;
    }

    public DnpEventProcessorBuilder withEventHandler(DnpEventHandlerRx eventHandlerRx) {
        this.eventHandlerRx = eventHandlerRx;
        return this;
    }

    public DnpEventProcessorBuilder withJsHandlerInfo(EventHandler jsHandlerInfo) {
        this.jsHandlerInfo = jsHandlerInfo;
        return this;
    }

    public DnpEventProcessorBuilder withJsContextPoolSupplier(
            Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.jsContextPoolSupplier = poolSupplier;
        return this;
    }

    public DnpEventProcessorBuilder withVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
        return this;
    }

    public DnpEventProcessorBuilder withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return this;
    }

    public DnpEventProcessorBuilder withMemcachedClientDelegateMap(
            Map<WVCacheConfigurationSettings, MemcachedClientDelegate> memcachedClientDelegateMap) {
        this.memcachedClientDelegateMap = memcachedClientDelegateMap;
        return this;
    }

    public DnpEventProcessorBuilder withPolicyVerifier(PolicyVerifier policyVerifier) {
        this.policyVerifier = policyVerifier;
        return this;
    }

    public DnpEventProcessorBuilder withPrefixLookupManagerVertex(PrefixLookupManagerVertex prefixLookupManagerVertex) {
        this.prefixLookupManagerVertex = prefixLookupManagerVertex;
        return this;
    }

    public DnpEventProcessorBuilder withScanRecord(ScanRecord scanRecord) {
        this.scanRecord = scanRecord;
        return this;
    }

    public DnpEventProcessorBuilder withApplicationCoordinator(ApplicationCoordinator coordinator) {
        this.applicationCoordinator = coordinator;
        return this;
    }

    public Vertx getVertx() {
        return vertx;
    }

    public JsonObject getConfig() {
        return config;
    }

    public String getLicensePlate() {
        return licensePlate;
    }

    public DnpEventHandler getEventHandler() {
        return eventHandler;
    }

    public DnpEventHandlerRx getEventHandlerRx() {
        return eventHandlerRx;
    }

    public EventHandler getJsHandlerInfo() {
        return jsHandlerInfo;
    }

    public Function<String, GenericReferencedObjectPool<GraalContext>> getJsContextPoolSupplier() {
        return jsContextPoolSupplier;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    public Map<WVCacheConfigurationSettings, MemcachedClientDelegate> getMemcachedClientDelegateMap() {
        return memcachedClientDelegateMap;
    }

    public String getPrefix() {
        return prefix;
    }

    public PolicyVerifier getPolicyVerifier() {
        return policyVerifier;
    }

    public PrefixLookupManagerVertex getPrefixLookupManager() {
        return prefixLookupManagerVertex;
    }

    public ScanRecord getScanRecord() {
        return scanRecord;
    }

    public ApplicationCoordinator getApplicationCoordinator() {
        return applicationCoordinator;
    }

    /**
     * Build the DNP event processor.
     *
     * @param prefix - Module prefix
     * @return DNP event processor
     */
    public Single<DnpEventProcessor> buildNonRx(String prefix) {
        return preflightCheck(prefix)
                .flatMap(x -> preflightCheckHandler())
                .flatMap(x -> buildProcessor())
                .toSingle();
    }

    /**
     * Build the DNP RX event processor.
     *
     * @param prefix - Module prefix
     * @return DNP event processor
     */
    public Single<DnpEventProcessorRx> buildRx(String prefix) {
        return preflightCheck(prefix)
                .flatMap(x -> preflightCheckHandlerRx())
                .flatMap(x -> buildProcessorRx())
                .toSingle();
    }

    /**
     * Build the DNP JS event processor.
     *
     * @param prefix - Module prefix
     * @return DNP event processor
     */
    public Single<DnpEventProcessorJs> buildJs(String prefix) {
        return preflightCheck(prefix)
                .flatMap(x -> preflightCheckHandlerJs())
                .flatMap(x -> buildProcessorJs())
                .toSingle();
    }

    /**
     * Build the DNP Generic RX event processor.
     *
     * @param prefix - Module prefix
     * @return DNP event processor
     */
    public Single<DnpEventProcessorGeneric> buildGeneric(String prefix) {
        return preflightCheck(prefix)
                .flatMap(x -> preflightCheckHandlerRx())
                .flatMap(x -> buildProcessorGeneric())
                .toSingle();
    }

    /**
     * Build the DNP Proxy event processor.
     *
     * @param prefix - Module prefix
     * @return DNP event processor
     */
    public Single<DnpProxyEventProcessor> buildProxy(String prefix) {
        return preflightCheck(prefix)
                .flatMap(x -> preflightCheckHandlerRx())
                .flatMap(x -> buildProxyProcessor())
                .toSingle();
    }

    /**
     * Build either RX or non-RX event processor, depending on how configured.
     *
     * @param prefix - Module prefex
     * @return Event processor
     */
    public Single<? extends TLEventProcessor> build(String prefix) {
        return preflightCheck(prefix)
                .flatMap(x -> isNull(eventHandler) ? buildProcessorRx() : buildProcessor())
                .toSingle();
    }

    private Try<Void> preflightCheck(String prefix) {
        this.prefix = prefix;
        return Try.run(() -> {
            if (!ObjectUtils.allNotNull(vertx, config, licensePlate, moduleContext, vaultKeyLoader)
                    || (isNull(eventHandler) && isNull(eventHandlerRx) && isNull(jsHandlerInfo))) {

                List<String> missing = Lists.newArrayList();
                if (isNull(vertx)) {
                    missing.add("vertx");
                }
                if (isNull(config)) {
                    missing.add("config");
                }
                if (isNull(licensePlate)) {
                    missing.add("licensePlate");
                }
                if (isNull(eventHandler) && isNull(eventHandlerRx) && isNull(jsHandlerInfo)) {
                    missing.add("eventHandler/eventHandlerRx/jsHandlerInfo");
                }
                if (isNull(vaultKeyLoader)) {
                    missing.add("vaultKeyLoader");
                }
                if (isNull(memcachedClientDelegateMap)) {
                    missing.add("memcachedClientDelegateMap");
                }
                throw new IllegalArgumentException("Builder missing required components: " + missing);
            }
        });
    }

    private Try<Void> preflightCheckHandler() {
        return Try.run(() -> {
            if (isNull(eventHandler)) {
                throw new IllegalArgumentException("Builder missing required components: [eventHandler]");
            }
        });
    }

    private Try<Void> preflightCheckHandlerRx() {
        return Try.run(() -> {
            if (isNull(eventHandlerRx)) {
                throw new IllegalArgumentException("Builder missing required components: [eventHandlerRx]");
            }
        });
    }

    private Try<Void> preflightCheckHandlerJs() {
        return Try.run(() -> {
            if (isNull(jsHandlerInfo)) {
                throw new IllegalArgumentException("Builder missing required components: [jsHandlerInfo]");
            }
            if (isNull(jsContextPoolSupplier)) {
                throw new IllegalArgumentException("Builder missing required components: [jsContextPoolSupplier]");
            }
        });
    }

    private Try<DnpEventProcessor> buildProcessor() {
        return Try.of(() -> new DnpEventProcessor(this));
    }

    private Try<DnpEventProcessorRx> buildProcessorRx() {
        return Try.of(() -> new DnpEventProcessorRx(this));
    }

    private Try<DnpEventProcessorJs> buildProcessorJs() {
        return Try.of(() -> new DnpEventProcessorJs(this));
    }

    private Try<DnpEventProcessorGeneric> buildProcessorGeneric() {
        return Try.of(() -> new DnpEventProcessorGeneric(this));
    }

    private Try<DnpProxyEventProcessor> buildProxyProcessor() {
        return Try.of(() -> new DnpProxyEventProcessor(this));
    }
}
