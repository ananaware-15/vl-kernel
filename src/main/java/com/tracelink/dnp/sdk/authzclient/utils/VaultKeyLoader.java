package com.tracelink.dnp.sdk.authzclient.utils;


import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.bouncycastle.openssl.PEMKeyPair;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;

import java.io.IOException;
import java.io.StringReader;
import java.security.KeyPair;
import java.security.PublicKey;

public class VaultKeyLoader {

    private static final String AUTH_SM_PUBLIC_KEY_PATH = "/keys";
    private static final String AUTH_SM_PUBLIC_KEY_NAME = "authzPublicKey";
    public static PublicKey authzPublicKey;

    private Context context;

    public VaultKeyLoader(Context context) {
        this.context =  context;
    }

    public Single<String> getPublicKeyFromVault() {
        return Try.ofNullable(new VaultClient(context))
                .map(Single::just)
                .getOrElseGet(Single::error)
                .flatMap(this::getKey);
    }

    private Single<String> getKey(VaultClient client) {
        return client.getGlobalSecret(AUTH_SM_PUBLIC_KEY_PATH,AUTH_SM_PUBLIC_KEY_NAME)
                .doOnSuccess(this::decodePublicKey)
                .doOnError(err -> context.log().error("failed to load secret key from vault", err));
    }

    /**
     *
     * @param key input pem key
     */
    private void decodePublicKey(String key){
        if(StringUtils.isNotEmpty(key)) {
            try{
                // parsing keypair
                PEMParser pemParser = new PEMParser(new StringReader(key));
                PEMKeyPair pemKeyPair = (PEMKeyPair) pemParser.readObject();

                // JCA format converter
                JcaPEMKeyConverter converter = new JcaPEMKeyConverter();
                KeyPair keyPair = converter.getKeyPair(pemKeyPair);
                pemParser.close();

                // Extract the public key
                authzPublicKey = keyPair.getPublic();

            } catch (IOException e) {
                context.log().error("successfully parsed the private key " + key);
                e.printStackTrace();
            }
        }else {
            context.log().error("public key from vault is null");
        }
    }
}
