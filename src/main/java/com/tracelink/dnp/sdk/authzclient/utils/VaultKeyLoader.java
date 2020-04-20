package com.tracelink.dnp.sdk.authzclient.utils;


import com.tracelink.dnp.api.context.Context;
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

    public PublicKey getPublicKey() {
        return publicKey;
    }

    private PublicKey publicKey;

    public VaultKeyLoader setContext(Context context) {
        this.context = context;
        return this;
    }

    private Context context;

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
        setContext(context);
        return Try.ofNullable(new VaultClient(context))
                .map(Single::just)
                .getOrElseGet(Single::error)
                .flatMap(this::getKey);
    }

    private Single<String> getKey(VaultClient client) {
        return client.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH, AUTH_SM_PUBLIC_KEY_NAME)
                .doOnSuccess(this::decodeSecretKey)
                .doOnError(err -> context.log().error("decodeSecretKey: failed to load secret key from vault", err));
    }

    /**
     *
     * @param pemKey input pem key
     */
    public void decodeSecretKey(String pemKey) {
        if (StringUtils.isNotEmpty(pemKey)) {
            context.log().info("decodeSecretKey: secret key length" + pemKey.length());
            pemKey = StringEscapeUtils.unescapeJava(pemKey.trim());
            try (PEMParser pemParser = new PEMParser(new StringReader(pemKey))) {
                SubjectPublicKeyInfo subjectPublicKeyInfo = (SubjectPublicKeyInfo) pemParser.readObject();
                JcaPEMKeyConverter converter = new JcaPEMKeyConverter();
                publicKey = converter.getPublicKey(subjectPublicKeyInfo);
                context.log().debug("decodeSecretKey: successfully parsed the key");
            } catch (IOException e) {
                context.log().error("decodeSecretKey: Failed to decode the public key", e);
            }
        } else {
            context.log().error("decodeSecretKey: public key not found");
        }
    }

}