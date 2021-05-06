package com.tracelink.dnp.sdk;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;

/**
 * Object to transport several clients available at the verticle level down to where MPF can use them.
 *
 * @author itopping
 */
public class MPFContextReqsCarrier {
    private VaultKeyLoader vaultKeyLoader;
    private PrefixLookupManagerVertex prefixLookupManager;
    private PolicyVerifier policyVerifier;

    /**
     * Instantiates a new MPF context carrier.
     *
     * @param vaultKeyLoader The vault key loader
     * @param policyVerifier policy Verifier instance
     * @param prefixLookupManager prefixLookupManager
     */
    public MPFContextReqsCarrier(VaultKeyLoader vaultKeyLoader, PrefixLookupManagerVertex prefixLookupManager,
                                 PolicyVerifier policyVerifier) {
        this.vaultKeyLoader = vaultKeyLoader;
        this.prefixLookupManager = prefixLookupManager;
        this.policyVerifier = policyVerifier;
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

    /**
     * Gets prefixLookupManager Instance
     * @return the prefix lookup Manager instance
     */
    public PrefixLookupManagerVertex getPrefixLookupManager() {
        return prefixLookupManager;
    }

    /**
     * Gets Policy Verifier Instance
     * @return the prefix lookup Manager instance
     */
    public PolicyVerifier getPolicyVerifier() {
        return policyVerifier;
    }

    /**
     * Sets PrefixLookupManager instance
     * @param prefixLookupManager prefixLookupManager
     */
    public void setPrefixLookupManager(PrefixLookupManagerVertex prefixLookupManager) {
        this.prefixLookupManager = prefixLookupManager;
    }
}
