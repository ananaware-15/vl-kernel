package com.tracelink.dnp.sdk.authzclient;


import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sm.VaultAdminClient;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.StringEscapeUtils;
import org.apache.commons.lang3.StringUtils;
import org.bouncycastle.asn1.x509.SubjectPublicKeyInfo;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

import java.io.IOException;
import java.io.StringReader;
import java.security.PublicKey;

public class VaultKeyLoader {

    private static final String AUTH_SM_PUBLIC_KEY_PATH = "/keys";
    private static final String AUTH_SM_PUBLIC_KEY_NAME = "authzPublicKey";
    private static VaultKeyLoader INSTANCE = null;
    private static final int RETRY_FOR_KEY = 2;
    private ContextLogger logger;
    private static final String ENV_MANAGER_APP_NAME = "environment-manager";
    private static final String AUTHZ_MANAGER_APP_NAME = "authorization-manager";

    public PublicKey getPublicKey() {
        return publicKey;
    }

    private PublicKey publicKey;

    private VaultKeyLoader(){}

    /**
     *
     * @return instance of the class
     */
    public static VaultKeyLoader getInstance() {
        if (INSTANCE == null) {
            INSTANCE = new VaultKeyLoader();
        }
        return INSTANCE;
    }

    /**
     *
     * @param context context
     * @return Single of secret key from the vault
     */
    public Single<String> getSecretFromVault(Context context) {
        logger = context.log();
        logger.info("getSecretFromVault(): start");
        String app = ApplicationContext.getAppName().orElse("");
        if (ENV_MANAGER_APP_NAME.equalsIgnoreCase(app) || AUTHZ_MANAGER_APP_NAME.equalsIgnoreCase(app)) {
            return Try.of(() -> new VaultAdminClient(context))
                    .map(Single::just)
                    .getOrElseGet(Single::error)
                    .doOnError(err -> logger.error("failed to get vaultAdminClient", err))
                    .flatMap(this::getKey);
        } else {
            return Try.of(() -> new VaultClient(context))
                    .map(Single::just)
                    .getOrElseGet(Single::error)
                    .doOnError(err -> logger.error("failed to get vaultClient", err))
                    .flatMap(this::getKey);
        }
    }

    private Single<String> getKey(SecretClientRx client) {
        logger.info("getKey(): received client");
        return client.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH, AUTH_SM_PUBLIC_KEY_NAME)
                .retry(RETRY_FOR_KEY)
                .doOnSuccess(this::decodeSecretKey)
                .doOnError(err -> logger.error("decodeSecretKey: failed to load secret key from vault", err));
    }

    /**
     *
     * @param pemKey input pem key
     */
    void decodeSecretKey(String pemKey) {
        if (StringUtils.isNotEmpty(pemKey)) {
            logger.info("decodeSecretKey: secret key length" + pemKey.length());
            pemKey = StringEscapeUtils.unescapeJava(pemKey.trim());
            try (PEMParser pemParser = new PEMParser(new StringReader(pemKey))) {
                SubjectPublicKeyInfo subjectPublicKeyInfo = (SubjectPublicKeyInfo) pemParser.readObject();
                JcaPEMKeyConverter converter = new JcaPEMKeyConverter();
                publicKey = converter.getPublicKey(subjectPublicKeyInfo);
                logger.info("decodeSecretKey: successfully parsed the key");
            } catch (IOException e) {
                logger.error("decodeSecretKey: Failed to decode the public key", e);
            }
        } else {
            logger.error("decodeSecretKey: public key not found");
        }
    }

}