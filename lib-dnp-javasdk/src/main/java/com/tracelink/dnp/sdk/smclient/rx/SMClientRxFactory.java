package com.tracelink.dnp.sdk.smclient.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.metric.MetricClient;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sm.VaultAdminClient;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.sm.VaultClientBase;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;

public class SMClientRxFactory {
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";

    private static final Object CREATE_LOCK = new Object();
    private static Map<String,SecretClientRx> secretClientRx = new ConcurrentHashMap<>();

    static SecretClientRx getSecretClientRx(String appName) {
        return secretClientRx.get(appName);
    }

    // Used by unit tests
    static void resetSecretClientRx() {
        SMClientRxFactory.secretClientRx = new ConcurrentHashMap<>();
    }

    /**
     * Return singleton of secret client, this client is used for every request
     * because the client has a timer to renew the token
     *
     * @param builder             dnp context builder
     * @param transportClientRx   transport client
     * @param configurationClient config client
     * @return Maybe of SecretClientRx
     */
    public static Maybe<SecretClientRx> getInstance(DnpContextBuilder builder,
                                                    TransportClientRx transportClientRx,
                                                    ConfigurationClient configurationClient) {
        ContextLogger logger = builder.getLogger();
        String appName = builder.getModuleContext().getAppName();

        if (Objects.isNull(secretClientRx.get(appName))) {
            synchronized (CREATE_LOCK) {
                if (secretClientRx.get(appName) == null) {
                    VaultClientBase vaultClient = createVaultClient(builder, transportClientRx, configurationClient);
                    if (PropertiesUtils.enableSecretClient()) {
                        return vaultClient.initialize()
                                .doOnComplete(() -> secretClientRx.put(appName,vaultClient))
                                .andThen(Maybe.defer(() -> Maybe.just(secretClientRx.get(appName))));
                    } else {
                        logger.warn("SMClient skipping vault client init for application");
                        secretClientRx.put(appName, vaultClient);
                    }
                }
            }
        }

        return Maybe.just(secretClientRx.get(appName));
    }

    /**
     * Create a secret client.
     *
     * @param vertx   - Vertx instance
     * @param context - DNP context
     * @return Secret Client
     */
    public static VaultClientBase createVaultClient(Vertx vertx, DnpContextRx context) {
        return createVaultClient(vertx,
                context.transport().events(),
                context.configuration(),
                context.log(),
                context.metric(),
                context.headers().event().appName());
    }

    private static VaultClientBase createVaultClient(DnpContextBuilder builder,
                                                     TransportClientRx transportClientRx,
                                                     ConfigurationClient configurationClient) {
        return createVaultClient(builder.getVertx(),
                transportClientRx.events(),
                configurationClient,
                builder.getLogger(),
                DefaultMetricRegistry.instance(builder.getModuleContext()),
                builder.getHeader().getContext().getAppName());
    }

    private static VaultClientBase createVaultClient(Vertx vertx,
                                                     EventClientRx eventClient,
                                                     ConfigurationClient configurationClient,
                                                     ContextLogger logger,
                                                     MetricClient metricClient,
                                                     String appName) {
        if (isAdminApp(appName)) {
            return new VaultAdminClient(vertx,
                    eventClient,
                    configurationClient,
                    logger,
                    metricClient);
        } else {
            return new VaultClient(vertx,
                    eventClient,
                    configurationClient,
                    logger,
                    metricClient);
        }
    }

    private static boolean isAdminApp(String appName) {
        return ENV_MANAGER_APP_NAME.equalsIgnoreCase(appName) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(appName);
    }
}
