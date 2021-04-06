package com.tracelink.dnp.sdk;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;

/**
 * Object to transport several clients available at the verticle level down to where MPF can use them.
 *
 * @author itopping
 */
public class MPFContextReqsCarrier {
    private VaultKeyLoader vaultKeyLoader;

    /**
     * Instantiates a new MPF context carrier.
     *
     * @param vaultKeyLoader The vault key loader
     */
    public MPFContextReqsCarrier(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
    }

    /**
     * Gets vault key loader.
     *
     * @return the vault key loader
     */
    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    /**
     * Sets vault key loader.
     *
     * @param vaultKeyLoader the vault key loader
     */
    public void setVaultKeyLoader(VaultKeyLoader vaultKeyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
    }
}
