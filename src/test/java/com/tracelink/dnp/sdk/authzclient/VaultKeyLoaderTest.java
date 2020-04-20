package com.tracelink.dnp.sdk.authzclient;


import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.sdk.authzclient.utils.VaultKeyLoader;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.junit.Assert;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.StringWriter;
import java.security.InvalidAlgorithmParameterException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.NoSuchProviderException;
import java.security.interfaces.ECPublicKey;
import java.security.spec.ECGenParameterSpec;

import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class VaultKeyLoaderTest {

    @Ignore
    public void testKeyParsing() {
        try {
            KeyPair pair = createECDSAKeyPair();
            VaultKeyLoader.getInstance().decodeSecretKey(createPEM(pair));
        } catch (Exception e) {
            e.printStackTrace();
        }
        ECPublicKey decodedKey =  (ECPublicKey)VaultKeyLoader.getInstance().getPublicKey();
        Assert.assertNotNull(decodedKey);
    }
    private KeyPair createECDSAKeyPair()
            throws InvalidAlgorithmParameterException, NoSuchAlgorithmException, NoSuchProviderException {

        KeyPairGenerator kpg = KeyPairGenerator.getInstance("ECDSA", new BouncyCastleProvider());
        kpg.initialize(new ECGenParameterSpec("prime256v1"));
        return kpg.generateKeyPair();
    }

    private String createPEM(KeyPair keyPair) throws IOException {
        StringWriter sw = new StringWriter();
        try (JcaPEMWriter pw = new JcaPEMWriter(sw)) {
            pw.writeObject(keyPair.getPublic());
        }
        return sw.toString();
    }
}
