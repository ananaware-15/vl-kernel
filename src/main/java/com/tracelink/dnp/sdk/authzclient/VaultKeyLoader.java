package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sm.VaultAdminClient;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.sm.VaultClientBase;
import com.tracelink.dnp.utils.ExponentialRetryRx;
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
    private static final String ENV_MANAGER_APP_NAME = "environment-manager";
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";
    private final VaultClientBase secretClient;
    private final ContextLogger logger;
    private PublicKey publicKey;

    /**
     * Constructor for rx context.
     *
     * @param vertx   - vertx instance
     * @param context - DNP RX context
     */
    public VaultKeyLoader(Vertx vertx, DnpContextRx context) {
        this.logger = context.log();
        String app = context.headers().event().appName();
        logger.info("Creating VaultKeyLoader with EventClientRx, app: {}", app);
        if (useAdminClient(app)) {
            secretClient = new VaultAdminClient(vertx,
                    context.transport().events(),
                    context.configuration(),
                    logger);
        } else {
            secretClient = new VaultClient(vertx,
                    context.transport().events(),
                    context.configuration(),
                    logger);
        }
    }

    /**
     * Constructor for non-rx context.
     *
     * @param vertx   - vertx instance
     * @param context - DNP context
     */
    public VaultKeyLoader(Vertx vertx, DnpContext context) {
        this.logger = context.log();
        String app = context.headers().event().appName();
        logger.info("Creating VaultKeyLoader with EventClient, app: {}", app);
        if (useAdminClient(app)) {
            secretClient = new VaultAdminClient(vertx,
                    context.transport().events(),
                    context.configuration(),
                    logger);
        } else {
            secretClient = new VaultClient(vertx,
                    context.transport().events(),
                    context.configuration(),
                    logger);
        }
    }

    // FOR TESTING ONLY
    public VaultKeyLoader(VaultClientBase client, ContextLogger logger) {
        this.logger = logger;
        this.secretClient = client;
    }

    /**
     * Loader initialization, must be called before any other
     *
     * @return Public key
     */
    public Single<PublicKey> initialize() {
        return secretClient.initialize()
                .toSingleDefault("")
                .flatMap(ign -> loadSecretFromVault())
                .doOnSuccess(pubKey -> this.publicKey = pubKey)
                .doOnError(ex -> logger.error("Failed to initialize vault key loader", ex))
                .doOnError(ex -> LivenessManager.getInstance()
                        .setAliveStatusFalse("Initializing Secret Client failed"));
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
     * Load public key from vault.
     *
     * @return The newly loaded public key
     */
    public Single<PublicKey> loadSecretFromVault() {
        ExponentialRetryRx retryRx = ExponentialRetryRx.builder()
                .withMaximumRetryCount(5)
                .withExponentialDelay(500, 2)
                .withMaximumDelayInMilliseconds(5000)
                .build();

        return secretClient.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH, AUTH_SM_PUBLIC_KEY_NAME)
                .retryWhen(retryRx)
                .doOnError(err -> logger.error("decodeSecretKey: failed to load public key from vault", err))
                .flatMap(this::decodeSecretKey);
    }

    private Single<PublicKey> decodeSecretKey(String pemKey) {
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

    private static boolean useAdminClient(String appName) {
        return ENV_MANAGER_APP_NAME.equalsIgnoreCase(appName) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(appName);
    }
}
