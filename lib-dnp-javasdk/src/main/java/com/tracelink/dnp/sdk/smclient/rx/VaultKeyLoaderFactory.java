package com.tracelink.dnp.sdk.smclient.rx;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoaderImpl;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public class VaultKeyLoaderFactory {

    private static final Map<String, Single<VaultKeyLoader>> VAULT_KEY_LOADERS_PER_APP = new ConcurrentHashMap<>();

    /**
     * Get a VaultKeyLoader instance.
     *
     * @return VaultKeyLoader
     */
    public static Maybe<VaultKeyLoader> getVaultKeyLoader() {
        return VAULT_KEY_LOADERS_PER_APP
                .values()
                .stream()
                .findFirst()
                .map(Maybe::fromSingle)
                .orElseGet(Maybe::empty);
    }

    /**
     * Get the VaultKeyLoader instance corresponding to the desired application, creating it if needed.
     *
     * @param context - DNP context
     * @return VaultKeyLoader
     */
    public static Single<VaultKeyLoader> getOrCreateInstance(DnpContextRx context) {
        var headers = context.headers();
        String appName = headers.event() == null ? headers.message().appName() : headers.event().appName();
        return VAULT_KEY_LOADERS_PER_APP.computeIfAbsent(appName, name -> createInstance(context).cache());
    }

    private static Single<VaultKeyLoader> createInstance(DnpContextRx context) {
        PropertiesUtils propertiesUtils = new PropertiesUtils();
        ContextLogger logger = context.log();
        Vertx vertx = VertxUtils.getInstance().getVertx().orElseGet(Vertx::vertx);

        TitleBanner.logAlert(logger, "SKIP VAULT INIT ["
                + (propertiesUtils.skipVaultInit() ? "ENABLED" : "DISABLED") + "]");

        if (propertiesUtils.debugVaultInst()) {
            TitleBanner.logAlert(logger, "DEBUG VAULT INST: [ENABLED]");
            VaultKeyLoader loader = TestInjector.getVaultKeyLoader();
            return loader.reload().map(ign -> loader);
        } else if (!propertiesUtils.skipVaultInit()) {
            return Single.just(context)
                    .flatMap(ctx -> Single.fromCallable(() -> new VaultKeyLoaderImpl(vertx, ctx))
                            .doOnSuccess(loader -> logger.info("Vault Key Loader created"))
                            .flatMap(loader -> loader.initialize().map(ign -> loader)))
                    .map(VaultKeyLoader.class::cast)
                    .doOnSuccess(ign -> logger.info("Vault Key Loader initialized"))
                    .doOnError(ex -> logger.error("Failed to initialize Vault Key Loader", ex));
        } else {
            return Single.just(context)
                    .map(ctx -> new VaultKeyLoaderImpl(vertx, ctx))
                    .map(VaultKeyLoader.class::cast)
                    .doOnSuccess(ign -> logger.info("Vault Key Loader created"));
        }
    }
}
