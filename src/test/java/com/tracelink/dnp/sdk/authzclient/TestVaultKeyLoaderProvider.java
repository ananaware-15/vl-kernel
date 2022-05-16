package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.LocalAuthzTokenClientFactory;
import com.tracelink.dnp.sm.VaultClientBase;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.powermock.reflect.Whitebox;

import java.security.PublicKey;

import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.doReturn;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.when;

public class TestVaultKeyLoaderProvider {
    public static VaultKeyLoader DEFAULT_KEY_LOADER = TestVaultKeyLoaderProvider.createVaultKeyLoader(
            UnitTestUtils.createUnitTestLogger(VaultKeyLoader.class));

    public static VaultKeyLoader createVaultKeyLoader(ContextLogger logger) {
        return createVaultKeyLoader(LocalAuthzTokenClientFactory.KEYS_AND_SIGNATURE.getLeft().getPublic(), logger);
    }

    public static VaultKeyLoader createVaultKeyLoader(PublicKey publicKey, ContextLogger logger) {
        VaultClientBase vaultClientBase = mock(VaultClientBase.class);
        when(vaultClientBase.getGlobalSecret(anyString(), anyString())).thenReturn(Single.just("This is a secret"));
        when(vaultClientBase.initialize()).thenReturn(Completable.complete());
        VaultKeyLoaderImpl vaultKeyLoader = spy(new VaultKeyLoaderImpl(vaultClientBase, logger));
        try {
            doReturn(Single.just(publicKey)).when(vaultKeyLoader).decodeSecretKey(anyString());
            Whitebox.invokeMethod(vaultKeyLoader, "saveKeyAndCreateTokenParser", publicKey);
        } catch (Exception e) {
            e.printStackTrace();
        }

        return vaultKeyLoader;
    }
}
