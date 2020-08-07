package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sm.VaultAdminClient;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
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
    private static volatile VaultKeyLoader INSTANCE = null;
    private static final Object LOCK = new Object();
    private Context defaultContext;
    private PublicKey publicKey;

    private VaultKeyLoader() {
    }

    /**
     * Get singleton instance.
     *
     * @return instance of the class
     */
    public static VaultKeyLoader getInstance() {
        if (INSTANCE == null) {
            synchronized (LOCK) {
                if (INSTANCE == null) {
                    INSTANCE = new VaultKeyLoader();
                }
            }
        }
        return INSTANCE;
    }

    /**
     * Get the current public key.
     *
     * @return Public key
     */
    public Try<PublicKey> getPublicKey() {
        return Try.ofNullable(publicKey);
    }

    /**
     * Set the default API context for any future calls.
     *
     * @param context - Default API context
     * @return The current instance
     */
    public VaultKeyLoader setDefaultContext(Context context) {
        defaultContext = context;
        return this;
    }

    /**
     * Load public key from vault.
     *
     * @return The newly loaded public key
     */
    public Try<PublicKey> loadSecretFromVault() {
        return Try.of(() -> loadSecretFromVault(defaultContext).blockingGet())
                .mapException(Throwable::getCause);
    }

    /**
     * Load public key from vault.
     *
     * @param context - API context
     * @return The newly loaded public key
     */
    public Single<PublicKey> loadSecretFromVault(Context context) {
        ContextLogger logger = context.log();
        logger.info("getSecretFromVault(): start");
        String app = ApplicationContext.getAppName().orElse("");
        if (ENV_MANAGER_APP_NAME.equalsIgnoreCase(app) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(app)) {
            return Single.fromCallable(() -> new VaultAdminClient(context))
                    .doOnError(err -> logger.error("failed to get vaultAdminClient", err))
                    .flatMap(client -> getKey(client, logger));
        } else {
            return Single.fromCallable(() -> new VaultClient(context))
                    .doOnError(err -> logger.error("failed to get vaultClient", err))
                    .flatMap(client -> getKey(client, logger));
        }
    }

    private Single<PublicKey> getKey(SecretClientRx client, ContextLogger logger) {
        return client.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH, AUTH_SM_PUBLIC_KEY_NAME)
                .retry(RETRY_FOR_KEY)
                .doOnError(err -> logger.error("decodeSecretKey: failed to load public key from vault", err))
                .flatMap(key -> decodeSecretKey(key, logger))
                .doOnSuccess(pk -> publicKey = pk);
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