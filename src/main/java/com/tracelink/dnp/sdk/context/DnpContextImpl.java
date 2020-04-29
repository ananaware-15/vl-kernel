package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.secret.SecretClient;
import com.tracelink.dnp.api.context.timer.TimerClient;
import com.tracelink.dnp.api.context.transport.TransportClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.WorldviewClient;
import com.tracelink.dnp.sdk.authzclient.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.timer.TimerClientImpl;
import com.tracelink.dnp.sdk.context.transport.TransportClientImpl;
import com.tracelink.dnp.sdk.context.worldview.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientsCache;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientImpl;
import com.tracelink.wv.common.model.tcp.DbConfig;

import java.util.Optional;

public class DnpContextImpl implements DnpContext {

    private final ConfigurationClient configurationClient;
    private final Headers headers;
    private final ContextLogger logger;
    private final TLAuthzTokenClient tokenClient;
    private final PolicyClient policyClient;
    private final TimerClient timerClient;
    private final SecretClient secretClient;
    private final TransportClient transportClient;
    private final WorldviewClient worldviewClient;

    /**
     * Construct new DnpContextImpl.
     *
     * @param builder - Builder to use for construction
     */
    public DnpContextImpl(DnpContextBuilder builder) {
        // Create standalone clients first
        this.configurationClient = new ConfigurationClientImpl(builder.getConfig());
        this.logger = builder.getLogger();
        this.tokenClient = new TLAuthzTokenClient(
                () -> Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                .orElseThrow(() -> new IllegalArgumentException("Public key not found")),
                builder.getHeader().getContext().getAuthzToken(),
                this.logger
                );
        this.headers = new HeadersImpl(this.tokenClient, builder.getHeader());

        this.timerClient = new TimerClientImpl(builder);
        this.transportClient = new TransportClientImpl(builder);

        // Remaining clients depend on previous clients being created
        this.policyClient = new DnpPolicyClientImpl(builder);
        this.secretClient = null;       // TODO
        this.worldviewClient = initWorldview(this.headers);
    }

    private WorldviewClient initWorldview(Headers headers) {
        return WorldviewClientImpl.builder()
                .withTLDB(getTldb(headers))
                .withS3(getS3(headers.event(), logger))
                .build();
    }

    private TLDBClient getTldb(Headers headers) {
        String appName = headers.event().appName();
        String dataspace = headers.event().dataSpace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return TLDBClientsCache.getInstance().getClient(DbConfig.builder()
                .setDbName(dbName)
                .setAppName(appName)
                .setDataspace(dataspace)
                .build())
                .get();
    }

    private static S3Client getS3(EventHeaders eventHeaders, ContextLogger logger) {
        return new AwsHub(eventHeaders, logger).getS3Client();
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
    public PolicyClient policy() {
        return policyClient;
    }

    @Override
    public TimerClient timer() {
        return timerClient;
    }

    @Override
    public SecretClient secret() {
        return secretClient;
    }

    @Override
    public TransportClient transport() {
        return transportClient;
    }

    @Override
    public WorldviewClient worldview() {
        return worldviewClient;
    }

    public static DnpContextBuilder builder() {
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.NON_RX);
    }
}
