package com.tracelink.dnp.sdk.context.observe;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.lakehousemanager.lakehousefactv1.Data;
import com.tracelink.dnp.pojos.lakehousemanager.lakehousefactv1.LakehouseManagerLakehouseFactV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class BusinessMetricClientBase {

    private static final String SCHEMA_ID_FIELD = "schemaId";
    private static final String SCHEMA_VERSION_FIELD = "schemaVersion";

    static final String LH_MESSAGE_TYPE = "lakehouse-manager:lakehouse-fact-messageType:v1";
    static final String LH_OPERATION_TYPE = "CREATE";
    static final String LH_SCHEMA_ID = "lakehouse-manager:lakehouseFact";
    static final int LH_SCHEMA_VERSION = 1;
    static final int LH_DATA_VERSION = 1;

    private final ContextLogger logger;
    private final ModuleContext moduleContext;
    private final HeadersInternalRequestHeaderV2 headers;
    private final TLAuthzTokenClient tokenClient;
    private final MessageClientRx messageClient;
    private final JsonSchemaManager schemaManager;

    protected BusinessMetricClientBase(BusinessMetricClientBase source) {
        this(source.logger, source.moduleContext, source.headers, source.tokenClient, source.messageClient);
    }

    protected BusinessMetricClientBase(ContextLogger logger,
                                       ModuleContext moduleContext,
                                       HeadersInternalRequestHeaderV2 headers,
                                       TLAuthzTokenClient tokenClient,
                                       MessageClientRx messageClient) {
        this(logger, moduleContext, headers, tokenClient, messageClient, JsonSchemaManager.getInstance(moduleContext));
    }

    protected BusinessMetricClientBase(ContextLogger logger,
                                       ModuleContext moduleContext,
                                       HeadersInternalRequestHeaderV2 headers,
                                       TLAuthzTokenClient tokenClient,
                                       MessageClientRx messageClient,
                                       JsonSchemaManager schemaManager) {
        this.logger = logger;
        this.moduleContext = moduleContext;
        this.headers = headers;
        this.tokenClient = tokenClient;
        this.messageClient = messageClient;
        this.schemaManager = schemaManager;
    }

    protected Completable sendMetrics(List<TLJsonObject> metrics, long timestamp) {
        Vertx vertx = VertxUtils.getInstance().getVertx().orElseGet(Vertx::vertx);

        List<Completable> publishes = metrics.stream()
                .map(metric -> parseMetric(metric)
                        .map(parsedMetric -> addDefaultTags(parsedMetric, timestamp))
                        .flatMap(parsedMetric -> validateSchema(parsedMetric, vertx))
                        .flatMapCompletable(this::publishMetric))
                .toList();

        return Completable.mergeDelayError(publishes);
    }

    private Single<ParsedMetric> parseMetric(TLJsonObject metric) {
        return Single.fromCallable(() -> {
            String schemaId = metric.getString(SCHEMA_ID_FIELD);
            Integer schemaVersion = metric.getInteger(SCHEMA_VERSION_FIELD);
            if (StringUtils.isEmpty(schemaId) || schemaVersion == null) {
                throw new ValidationException("Metric must contain schemaId and schemaVersion");
            }

            return new ParsedMetric(schemaId, schemaVersion, metric);
        });
    }

    private ParsedMetric addDefaultTags(ParsedMetric parsedMetric, long timestamp) {
        TLJsonObject metric = parsedMetric.metric();
        metric.put("ownerId", headers.getContext().getOwnerId());
        metric.put("contextualOwnerId", headers.getContextualOwner());
        metric.put("createdByUserId", tokenClient.getUserId());

        TLJsonObject data = metric.getJsonObject("data", metric);
        data.put("applicationName", moduleContext.getApplicationName());
        data.put("timestamp", timestamp);
        return parsedMetric;
    }

    private Single<ParsedMetric> validateSchema(ParsedMetric parsedMetric, Vertx vertx) {
        return schemaManager.validateJson(vertx, moduleContext.getApplicationName(), parsedMetric.metricJson(),
                parsedMetric.topic(), logger).toSingleDefault(parsedMetric);
    }

    private Completable publishMetric(ParsedMetric parsedMetric) {
        var data = new Data()
                .withFactOperationType(LH_OPERATION_TYPE)
                .withFactSchemaName(parsedMetric.schemaId())
                .withFactSchemaVersion(parsedMetric.schemaVersion())
                .withFactPayload(parsedMetric.metricJson());

        var fact = new LakehouseManagerLakehouseFactV1()
                .withId(uuid())
                .withSchemaId(LH_SCHEMA_ID)
                .withSchemaVersion(LH_SCHEMA_VERSION)
                .withData(data)
                .withDataVersion(LH_DATA_VERSION)
                .withCreatedByAgentId(tokenClient.getAgentId())
                .withCreatedByUserId(tokenClient.getUserId())
                .withCreationDateTime(utcNow())
                .withOwnerId(headers.getContext().getOwnerId())
                .withContextualOwnerId(headers.getContextualOwner());

        return messageClient.publishFact(LH_MESSAGE_TYPE, fact);
    }

    private record ParsedMetric(String schemaId, int schemaVersion, TLJsonObject metric) {

        String topic() {
            return schemaId + ":V" + schemaVersion;
        }

        String metricJson() {
            return metric.toString();
        }
    }
}
