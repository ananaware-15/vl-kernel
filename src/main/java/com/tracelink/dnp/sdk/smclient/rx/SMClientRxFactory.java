package com.tracelink.dnp.sdk.smclient.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sm.VaultClient;
import io.reactivex.Maybe;
import org.apache.commons.lang3.BooleanUtils;

public class SMClientRxFactory {
    public static final String ENV_MANAGER_APP_NAME = "environment-manager";
    public static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";
    private static SecretClientRx secretClientRx;

    public static SecretClientRx getSecretClientRx() {
        return secretClientRx;
    }

    public static void setSecretClientRx(SecretClientRx secretClientRx) {
        SMClientRxFactory.secretClientRx = secretClientRx;
    }

    /**
     * return singleton of secret client, this client is used for every request
     * because the client has a timer to renew the token
     * @param builder dnp context builder
     * @param transportClientRx transport client
     * @param configurationClient config client
     * @return Maybe of SecretClientRx
     */
    public static Maybe<SecretClientRx> getInstance(DnpContextBuilder builder,
                                                                 TransportClientRx transportClientRx,
                                                                 ConfigurationClient configurationClient) {
        Boolean enableSMClient = configurationClient.getValue("enableSMClient", Boolean.class);
        String appName = builder.getHeader().getContext().getAppName();
        ContextLogger logger = builder.getLogger();

        if (secretClientRx == null) {
            synchronized (SMClientRxFactory.class) {
                if (secretClientRx == null) {
                    VaultClient vaultClientRx = new VaultClient(builder.getVertx(),
                            transportClientRx.events(), configurationClient, builder.getLogger());
                    if (PropertiesUtils.enableSecretClient()
                            && !ENV_MANAGER_APP_NAME.equalsIgnoreCase(appName)
                            && !AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(appName)) {
                        return vaultClientRx.initialize()
                                .doOnComplete(() -> secretClientRx = vaultClientRx)
                                .andThen(Maybe.defer(() -> Maybe.just(secretClientRx)));
                    } else {
                        logger.warn("skip init smClientRx, "
                                + "applicationName: " + appName + " enableSMClient: " + enableSMClient);
                        secretClientRx = vaultClientRx;
                        return Maybe.just(secretClientRx);
                    }
                } else {
                    return Maybe.just(secretClientRx);
                }
            }
        } else {
            return Maybe.just(secretClientRx);
        }
    }
}
