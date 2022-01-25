package com.tracelink.dnp.sdk.smclient.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sm.VaultClient;
import io.reactivex.Maybe;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.ENV_MANAGER_APP_NAME;

public class SMClientRxFactory {
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";

    private static final Object CREATE_LOCK = new Object();
    private static SecretClientRx secretClientRx;

    public static SecretClientRx getSecretClientRx() {
        return secretClientRx;
    }

    // Used by unit tests
    static void resetSecretClientRx() {
        SMClientRxFactory.secretClientRx = null;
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
        String appName = builder.getHeader().getContext().getAppName();
        ContextLogger logger = builder.getLogger();

        if (secretClientRx == null) {
            synchronized (CREATE_LOCK) {
                if (secretClientRx == null) {
                    VaultClient vaultClientRx = new VaultClient(builder.getVertx(),
                            transportClientRx.events(), configurationClient, builder.getLogger(),
                            DefaultMetricRegistry.instance(builder.getModuleContext()));
                    if (PropertiesUtils.enableSecretClient() && !isAdminApp(appName)) {
                        return vaultClientRx.initialize()
                                .doOnComplete(() -> secretClientRx = vaultClientRx)
                                .andThen(Maybe.defer(() -> Maybe.just(secretClientRx)));
                    } else {
                        logger.warn("SMClient skipping vault client init for application");
                        secretClientRx = vaultClientRx;
                    }
                }
            }
        }

        return Maybe.just(secretClientRx);
    }

    public static boolean isAdminApp(String appName) {
        return ENV_MANAGER_APP_NAME.equalsIgnoreCase(appName) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(appName);
    }
}
