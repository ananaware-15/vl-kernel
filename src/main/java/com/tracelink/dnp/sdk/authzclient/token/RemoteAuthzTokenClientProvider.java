package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;

import java.util.Optional;

class RemoteAuthzTokenClientProvider {

    public TLAuthzTokenClient getInstance(DnpContextBuilder builder) {
        return new TLAuthzTokenClient(
                () -> Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                        .orElseThrow(() -> new IllegalArgumentException("Vault Public Key not found")),
                builder.getHeader().getContext().getAuthzToken(),
                builder.getLogger()
        );
    }
}
