package com.tracelink.dnp.sdk.context.rx;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.context.timer.rx.TimerClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.policy.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.authzclient.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.context.transport.rx.TransportClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.AwsHubRx;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientsRxCache;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.wv.common.model.tcp.DbConfig;

import java.util.Optional;

public class DnpContextRxImpl implements DnpContextRx {

    private final ConfigurationClient configurationClient;
    private final Headers headers;
    private final ContextLogger logger;
    private final TLAuthzTokenClient tokenClient;
    private final PolicyClientRx policyClient;
    private final TimerClientRx timerClient;
    private final SecretClientRx secretClient;
    private final TransportClientRx transportClient;
    private final WorldviewClientRx worldviewClient;

    /**
     * Construct new DnpContextRxImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextRxImpl(DnpContextBuilder builder) {
        // Create standalone clients first
        this.logger = builder.getLogger();
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.tokenClient = new TLAuthzTokenClient(
                () -> Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                        .orElseThrow(() -> new IllegalArgumentException("Public key not found")),
                builder.getHeader().getContext().getAuthzToken(),
                this.logger
        );
        this.headers = new HeadersImpl(this.tokenClient, builder.getHeader());

        this.timerClient = new TimerClientRxImpl(builder);
        this.transportClient = new TransportClientRxImpl(builder);

        // Remaining clients depend on previous clients being created
        this.policyClient = new DnpPolicyClientRxImpl(builder);
        this.secretClient = null;       // TODO
        this.worldviewClient = initWorldview(this.headers);
    }

    private WorldviewClientRx initWorldview(Headers headers) {
        return WorldviewClientRxImpl.builder()
                .withTLDB(getTldb(headers))
                .withS3(getS3(headers.event(), logger))
                .build();
    }

    private TLDBClientRx getTldb(Headers headers) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return TLDBClientsRxCache.getInstance().getClient(DbConfig.builder()
                .setDbName(dbName)
                .setAppName(appName)
                .setDataspace(dataspace)
                .build())
                .get();
    }

    private static S3ClientRx getS3(EventHeaders eventHeaders, ContextLogger logger) {
        return new AwsHubRx(eventHeaders, logger).getS3ClientRx();
    }

    @Override
    public ConfigurationClient configuration() {
        return configurationClient;
    }

    @Override
    public Headers headers() {
        return headers;
    }

    @Override
    public ContextLogger log() {
        return logger;
    }

    @Override
    public PolicyClientRx policy() {
        return policyClient;
    }

    @Override
    public SecretClientRx secret() {
        return secretClient;
    }

    @Override
    public TimerClientRx timer() {
        return timerClient;
    }

    @Override
    public TransportClientRx transport() {
        return transportClient;
    }

    @Override
    public WorldviewClientRx worldview() {
        return worldviewClient;
    }
}
