package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sm.VaultClient;
import io.reactivex.Single;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.io.IOException;
import java.io.StringWriter;
import java.security.InvalidAlgorithmParameterException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.spec.ECGenParameterSpec;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({VaultClient.class, VaultKeyLoader.class})
public class VaultKeyLoaderTest {

    @Mock
    private VaultClient vaultClient;

    @BeforeClass
    public static void beforeAll() {
        Context context = PowerMockito.mock(Context.class);

        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        PowerMockito.when(context.log()).thenReturn(logger);

        VaultKeyLoader.getInstance().setDefaultContext(context);
    }

    @Before
    public void beforeEach() throws Exception {
        vaultClient = PowerMockito.mock(VaultClient.class);
        PowerMockito.whenNew(VaultClient.class).withAnyArguments().thenReturn(vaultClient);
    }

    @Test
    public void testLoadSecretFromVault() throws Exception {
        KeyPair pair = createECDSAKeyPair();
        String pemKey = createPEM(pair);
        PowerMockito.when(vaultClient.getGlobalSecret(anyString(), anyString())).thenReturn(Single.just(pemKey));

        VaultKeyLoader.getInstance().loadSecretFromVault()
                .doOnSuccess(publicKey -> {
                    assertThat(publicKey, is(not(nullValue())));
                    assertThat(publicKey.getAlgorithm(), is(not(emptyOrNullString())));
                })
                .test()
                .assertNoErrors();
    }

    private KeyPair createECDSAKeyPair() throws InvalidAlgorithmParameterException, NoSuchAlgorithmException {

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
