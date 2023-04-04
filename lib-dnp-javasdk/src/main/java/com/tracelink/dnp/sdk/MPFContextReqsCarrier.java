package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import org.apache.commons.lang3.ObjectUtils;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Object to transport several clients available at the verticle level down to where MPF can use them.
 *
 * @author itopping
 */
public class MPFContextReqsCarrier {
    private final VaultKeyLoader vaultKeyLoader;
    private final PrefixLookupManagerVertex prefixLookupManager;
    private final PolicyVerifier policyVerifier;
    private final ApplicationCoordinator coordinator;
    private final Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier;

    /**
     * Instantiates a new MPF context carrier.
     *
     * @param vaultKeyLoader      The vault key loader
     * @param prefixLookupManager Prefix Lookup Manager
     * @param policyVerifier      Policy Verifier instance
     * @param coordinator         Application coordinator
     * @param poolSupplier        Graal context pool supplier
     */
    public MPFContextReqsCarrier(VaultKeyLoader vaultKeyLoader,
                                 PrefixLookupManagerVertex prefixLookupManager,
                                 PolicyVerifier policyVerifier,
                                 ApplicationCoordinator coordinator,
                                 Function<String, GenericReferencedObjectPool<GraalContext>> poolSupplier) {
        this.vaultKeyLoader = vaultKeyLoader;
        this.prefixLookupManager = prefixLookupManager;
        this.policyVerifier = policyVerifier;
        this.coordinator = coordinator;
        this.poolSupplier = poolSupplier;
    }

    /**
     * Returns true if all required items are not null.
     *
     * @return {@code true} if all items are not null;  {@code false} otherwise.
     */
    public boolean allNotNull() {
        return ObjectUtils.allNotNull(vaultKeyLoader, prefixLookupManager, policyVerifier, poolSupplier);
    }

    /**
     * Get the list of missing items (for when {@code allNotNull()} returns {@code false}).
     *
     * @return List of missing items
     */
    public List<String> missing() {
        List<String> missing = Lists.newArrayList();
        if (Objects.isNull(vaultKeyLoader)) {
            missing.add("vaultKeyLoader");
        }
        if (Objects.isNull(prefixLookupManager)) {
            missing.add("prefixLookupManager");
        }
        if (Objects.isNull(policyVerifier)) {
            missing.add("policyVerifier");
        }
        if (Objects.isNull(poolSupplier)) {
            missing.add("poolSupplier");
        }

        return missing;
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
     * Gets prefixLookupManager Instance.
     *
     * @return the prefix lookup Manager instance
     */
    public PrefixLookupManagerVertex getPrefixLookupManager() {
        return prefixLookupManager;
    }

    /**
     * Gets Policy Verifier Instance.
     *
     * @return the prefix lookup Manager instance
     */
    public PolicyVerifier getPolicyVerifier() {
        return policyVerifier;
    }

    /**
     * Gets the Application Coordinator.
     *
     * @return ApplicationCoordinator
     */
    public ApplicationCoordinator getCoordinator() {
        return coordinator;
    }

    /**
     * Gets the Graal Context pool supplier.
     *
     * @return Pool supplier
     */
    public Function<String, GenericReferencedObjectPool<GraalContext>> getPoolSupplier() {
        return poolSupplier;
    }

    /**
     * Creates an mpf context reqs carrier to transport clients down to mpf level to use them.
     *
     * @param builder dnp context builder
     * @return mpf context reqs carrier
     */
    public static MPFContextReqsCarrier createContextReqsCarrier(DnpContextBuilder builder) {
        return new MPFContextReqsCarrier(
                builder.getVaultKeyLoader(),
                builder.getPrefixLookupManager(),
                builder.getPolicyVerifier(),
                builder.getApplicationCoordinator(),
                builder.getJsContextPoolSupplier());
    }
}
