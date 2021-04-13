package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sm.VaultAdminClient;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.sm.VaultClientBase;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.commons.lang3.StringUtils;
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

import java.io.StringReader;
import java.security.PublicKey;

public class VaultKeyLoader {

    private static final String AUTH_SM_PUBLIC_KEY_PATH = "/keys";
    private static final String AUTH_SM_PUBLIC_KEY_NAME = "authzPublicKey";
    private static final int RETRY_FOR_KEY = 2;
    private static final String ENV_MANAGER_APP_NAME = "environment-manager";
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";
    private PublicKey publicKey;
    private final VaultClientBase secretClient;
    private ContextLogger logger;

    /**
     * Constructor for legacy context
     * @param vertx - vertx instance
     * @param context - legacy context
     */
    public VaultKeyLoader(Vertx vertx, Context context) {
        logger = context.log();
        String app = ApplicationContext.getAppName().orElse("");
        logger.info("Creating VaultKeyLoader with legacy context, app: {}", app);
        if (ENV_MANAGER_APP_NAME.equalsIgnoreCase(app) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(app)) {
            secretClient = new VaultAdminClient(vertx, context, context.configuration(), context.log());
        } else {
            secretClient = new VaultClient(vertx, context, context.configuration(), context.log());
        }
    }

    /**
     * Constructor for rx context
     * @param vertx - vertx instance
     * @param eventClient - the rx event client
     * @param configuration - the dnp configuration client
     * @param logger - the logger
     */
    public VaultKeyLoader(Vertx vertx, EventClientRx eventClient,
                ConfigurationClient configuration, ContextLogger logger) {
        this.logger = logger;
        String app = ApplicationContext.getAppName().orElse("");
        logger.info("Creating VaultKeyLoader with EventClientRx, app: {}", app);
        if (ENV_MANAGER_APP_NAME.equalsIgnoreCase(app) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(app)) {
            secretClient = new VaultAdminClient(vertx, eventClient, configuration, logger);
        } else {
            secretClient = new VaultClient(vertx, eventClient, configuration, logger);
        }
    }

    /**
     * Constructor for context
     * @param vertx - vertx instance
     * @param eventClient - the event client
     * @param configuration - the dnp configuration client
     * @param logger - the logger
     */
    public VaultKeyLoader(Vertx vertx, EventClient eventClient,
                ConfigurationClient configuration, ContextLogger logger) {
        this.logger = logger;
        String app = ApplicationContext.getAppName().orElse("");
        logger.info("Creating VaultKeyLoader with EventClient, app: {}", app);
        if (ENV_MANAGER_APP_NAME.equalsIgnoreCase(app) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(app)) {
            secretClient = new VaultAdminClient(vertx, eventClient, configuration, logger);
        } else {
            secretClient = new VaultClient(vertx, eventClient, configuration, logger);
        }
    }

    // FOR TESTING ONLY
    public VaultKeyLoader(VaultClientBase client, ContextLogger logger) {
        this.logger = logger;
        this.secretClient = client;
    }

    /**
     * Loader initialization, must be called before any other
     * @return Public key
     */
    public Single<PublicKey> initialize() {
        return secretClient.initialize()
                    .doOnError(err -> {
                        logger.error("failed to get vaultAdminClient", err);
                        LivenessManager.getInstance().setAliveStatusFalse("Initializing Secret Client Failed");
                    })
                    .toSingleDefault("")
                    .flatMap(ign -> getKey(secretClient, logger))
                    .doOnSuccess(pubKey -> this.publicKey = pubKey);
    }

    /**
     * Get the current public key.
     *
     * @return Public key
     */
    public Try<PublicKey> getPublicKey() {
        return Try.ofNullable(publicKey)
                .onFailure(ex -> logger.error("The public key for VaultKeyLoader is null. "
                        + "Usually this happens when the Vault is not available "));
    }

    /**
     * Set the default API context for any future calls.
     *
     * @param contextLogger - Default API context
     * @return The current instance
     */
    public VaultKeyLoader setContextLogger(ContextLogger contextLogger) {
        this.logger = contextLogger;
        return this;
    }

    /**
     * Load public key from vault.
     *
     * @return The newly loaded public key
     */
    public Single<PublicKey> loadSecretFromVault() {
        logger.info("Start secret load from vault");
        return getKey(secretClient, logger);
    }

    private Single<PublicKey> getKey(SecretClientRx client, ContextLogger logger) {
        return client.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH, AUTH_SM_PUBLIC_KEY_NAME)
                .retry(RETRY_FOR_KEY)
                .doOnError(err -> logger.error("decodeSecretKey: failed to load public key from vault", err))
                .flatMap(key -> decodeSecretKey(key, logger));
    }

    private Single<PublicKey> decodeSecretKey(String pemKey, ContextLogger logger) {
        return Try.success(pemKey)
                .filter(StringUtils::isNotEmpty)
                .peek(key -> logger.info("decodeSecretKey: secret key length: {}", key.length()))
                .map(key -> StringEscapeUtils.unescapeJava(key.trim()))
                .flatMapTry(key -> {
                    try (PEMParser pemParser = new PEMParser(new StringReader(key))) {
                        SubjectPublicKeyInfo subjectPublicKeyInfo = (SubjectPublicKeyInfo) pemParser.readObject();
                        JcaPEMKeyConverter converter = new JcaPEMKeyConverter();
                        return Try.ofNullable(converter.getPublicKey(subjectPublicKeyInfo))
                                .onSuccess(pk -> logger.info("decodeSecretKey: successfully parsed public key"));
                    }
                })
                .onFailure(ex -> logger.error("decodeSecretKey: failed to decode public key", ex))
                .toSingle();
    }
}
