package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sm.VaultClient;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.reflect.FieldUtils;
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
import java.security.PublicKey;
import java.security.spec.ECGenParameterSpec;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({VaultClient.class, LivenessManager.class})
public class VaultKeyLoaderTest {

    @Mock
    private VaultClient vaultClient;

    private static DnpContext context;
    private static ConfigurationClient configurationClient;

    @BeforeClass
    public static void beforeAll() {
        context = mock(DnpContext.class);
        configurationClient = mock(ConfigurationClient.class);

        ContextLogger logger = mock(ContextLogger.class);
        when(context.log()).thenReturn(logger);

        when(context.configuration()).thenReturn(configurationClient);
    }

    @Before
    public void beforeEach() throws Exception {
        vaultClient = mock(VaultClient.class);
        PowerMockito.whenNew(VaultClient.class).withAnyArguments().thenReturn(vaultClient);
    }

    @Test
    public void testLoadSecretFromVault() throws Exception {
        KeyPair pair = createECDSAKeyPair();
        String pemKey = createPEM(pair);
        when(vaultClient.getGlobalSecret(anyString(), anyString())).thenReturn(Single.just(pemKey));
        VaultKeyLoader vaultKeyLoader = new VaultKeyLoaderImpl(vaultClient, context.log());

        vaultKeyLoader.reload()
                .doOnSuccess(parser -> {
                    PublicKey publicKey = (PublicKey) FieldUtils.readDeclaredField(vaultKeyLoader, "publicKey", true);
                    assertThat(publicKey.getAlgorithm(), is(not(emptyOrNullString())));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitialize_Success() throws InvalidAlgorithmParameterException,
            NoSuchAlgorithmException, IOException {

        LivenessManager livenessManager = mock(LivenessManager.class);

        PowerMockito.mockStatic(LivenessManager.class);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);

        when(vaultClient.initialize()).thenReturn(Completable.complete());

        KeyPair pair = createECDSAKeyPair();
        String pemKey = createPEM(pair);
        when(vaultClient.getGlobalSecret(anyString(), anyString())).thenReturn(Single.just(pemKey));

        VaultKeyLoader vaultKeyLoader = new VaultKeyLoaderImpl(vaultClient, context.log());
        vaultKeyLoader.initialize()
                .doOnSuccess(publicKey -> {
                    assertThat(publicKey.getAlgorithm(), is(not(emptyOrNullString())));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitialize_Failed() throws InvalidAlgorithmParameterException,
            NoSuchAlgorithmException, IOException {

        LivenessManager livenessManager = mock(LivenessManager.class);
        PowerMockito.doNothing().when(livenessManager).setAliveStatusFalse("Initializing Secret Client Failed");

        PowerMockito.mockStatic(LivenessManager.class);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);

        Exception initializeError = new Exception("initializeError");
        when(vaultClient.initialize()).thenReturn(Completable.error(initializeError));

        KeyPair pair = createECDSAKeyPair();
        String pemKey = createPEM(pair);
        when(vaultClient.getGlobalSecret(anyString(), anyString())).thenReturn(Single.just(pemKey));

        VaultKeyLoader vaultKeyLoader = new VaultKeyLoaderImpl(vaultClient, context.log());
        vaultKeyLoader.initialize()
                .test()
                .assertErrorMessage(initializeError.getMessage())
                .awaitDone(10, TimeUnit.SECONDS);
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
