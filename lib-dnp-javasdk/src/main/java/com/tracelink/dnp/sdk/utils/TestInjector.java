package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;

public class TestInjector {

    private static VaultKeyLoader vaultKeyLoader;

    // This is for testing only
    public static void setVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        TestInjector.vaultKeyLoader = vaultKeyLoader;
    }

    public static VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }
}
