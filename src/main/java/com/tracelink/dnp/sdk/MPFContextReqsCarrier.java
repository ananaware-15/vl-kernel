package com.tracelink.dnp.sdk;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;

/**
 * Object to transport several clients available at the verticle level down to where MPF can use them.
 *
 * @author itopping
 */
public class MPFContextReqsCarrier {
    private VaultKeyLoader vaultKeyLoader;
    private TLOpaClient tlOpaClient;
    private TLPolicyLoader tlPolicyLoader;

    /**
     * Instantiates a new MPF context carrier.
     *
     * @param vaultKeyLoader The vault key loader
     * @param tlOpaClient    The TL opa client
     * @param tlPolicyLoader The TL policy loader
     */
    public MPFContextReqsCarrier(VaultKeyLoader vaultKeyLoader,
                                 TLOpaClient tlOpaClient,
                                 TLPolicyLoader tlPolicyLoader) {
        this.vaultKeyLoader = vaultKeyLoader;
        this.tlOpaClient = tlOpaClient;
        this.tlPolicyLoader = tlPolicyLoader;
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
     * Gets TL opa client.
     *
     * @return the tl opa client
     */
    public TLOpaClient getTlOpaClient() {
        return tlOpaClient;
    }

    /**
     * Sets TL opa client.
     *
     * @param tlOpaClient the tl opa client
     */
    public void setTlOpaClient(TLOpaClient tlOpaClient) {
        this.tlOpaClient = tlOpaClient;
    }

    /**
     * Gets TL policy loader.
     *
     * @return the tl policy loader
     */
    public TLPolicyLoader getTlPolicyLoader() {
        return tlPolicyLoader;
    }

    /**
     * Sets TL policy loader.
     *
     * @param tlPolicyLoader the tl policy loader
     */
    public void setTlPolicyLoader(TLPolicyLoader tlPolicyLoader) {
        this.tlPolicyLoader = tlPolicyLoader;
    }


}
