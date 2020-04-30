package com.tracelink.dnp.sdk.authzclient.vault;

import org.apache.commons.lang3.StringUtils;

/**
 * The public key factory singleton implementation.
 */
public class PublicKeyFactoryImpl {
    private static PublicKeyFactory singleInstance = null;

    private PublicKeyFactoryImpl() {}

    /**
     * Returns the public key factory instance.
     * Usage: Defaults to vault public key factory. If a developer wants to run locally they must set
     * the USE_LOCAL_PUBLIC_KEY ENV variable.
     * @return Returns either the vault or the local public key factory based on the environment configuration.
     */
    public static PublicKeyFactory getInstance() {
        if (singleInstance != null) {
            return singleInstance;
        }

        String useLocalPublicKey = System.getenv("USE_LOCAL_PUBLIC_KEY");
        // TODO: use properties file setting islocal
        if (StringUtils.isNotEmpty(useLocalPublicKey) && Boolean.getBoolean(useLocalPublicKey)) {
            singleInstance = new LocalPublicKeyFactory();
            return singleInstance;
        }
        singleInstance = new VaultPublicKeyFactory();
        return singleInstance;
    }
}
