package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.tldb.ESTypeEnum;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import software.amazon.awssdk.services.firehose.FirehoseClient;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponse;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ElasticSearchClientImpl implements ElasticSearchClient {

    private final RestClient elasticsearchRestClient;
    private final FirehoseClient firehoseClient;
    private final EventHeaders eventHeaders;

    /**
     *
     * @param elasticsearchRestClient elasticSearchRestClient
     * @param firehoseClient firehoseClient
     * @param eventHeaders eventHeaders
     */
    public ElasticSearchClientImpl(RestClient elasticsearchRestClient,
                                   FirehoseClient firehoseClient,
                                   EventHeaders eventHeaders) {
        this.elasticsearchRestClient = elasticsearchRestClient;
        this.firehoseClient = firehoseClient;
        this.eventHeaders = eventHeaders;
    }

    /**
     * {@inheritDoc}
     */
    public Try<Response> index(ESTypeEnum indexType, List<String> payload) {

        return Try.of(() -> {
            String requestBody = payload.stream().map(doc -> {
                JsonObject indexLine = JsonObject.of(
                        Map.of("index", JsonObject.of(
                                Map.of("_index", getIndexByType(indexType),
                                        "_type", "_doc"
                                ))));

                return indexLine.toString() + "\n" + doc;
            }).collect(Collectors.joining("\n"));

            Request request = new Request(
                    "POST",
                    String.format("/_bulk"));
            request.setJsonEntity(requestBody + "\n");
            return elasticsearchRestClient.performRequest(request);
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Response> update(ESTypeEnum esTypeEnum, List<String> list) {
        return null;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Response> upsert(ESTypeEnum esTypeEnum, List<String> list) {
        return null;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<Response> get(ESTypeEnum indexType, List<String> keys) {
        return Try.of(() -> {
            String schemaName = "employee";
            JsonObject query = JsonObject.of(
                    Map.of("query", schemaName + ".\\*:(" + String.join(" OR ", keys) + ")"
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "GET",
                    String.format("/%s/_search", getIndexByType(indexType)));
            request.setJsonEntity(requestBody);
            return elasticsearchRestClient.performRequest(request);
        });

    }

    /**
     * {@inheritDoc}
     */
    public Try<Response> delete(ESTypeEnum indexType, List<String> keys) {
        return Try.of(() -> {
            String schemaName = "employee";
            JsonObject query = JsonObject.of(
                    Map.of("query", schemaName + ".\\*:(" + String.join(" OR ", keys) + ")"
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "POST",
                    String.format("/%s/_delete_by_query", getIndexByType(indexType)));
            request.setJsonEntity(requestBody);
            return elasticsearchRestClient.performRequest(request);
        });
    }

    /**
     * {@inheritDoc}
     */
    public Try<Response> search(ESTypeEnum indexType,
                                QueryObject queryObject) {
        return Try.of(() -> {

            JsonObject query = JsonObject.of(
                    Map.of("query",  "data.\\*:(" + queryObject.getQueryString() + ") AND "
                            + "schemaId:\"" + queryObject.getSchemaId() + "\""
                    ));
            JsonObject queryString = JsonObject.of(Map.of("query_string", query));
            String requestBody = JsonObject.of(Map.of("query", queryString)).toString();

            Request request = new Request(
                    "GET",
                    String.format("/%s/_search", getIndexByType(indexType)));
            request.setJsonEntity(requestBody);
            return elasticsearchRestClient.performRequest(request);
        });
    }

    private String getIndexByType(ESTypeEnum indexType) {
        switch (indexType) {
            case MUTABLE:
                return "mutable";
            case WRITE_ONCE:
                return "write_once";
            default:
                return "mutable";
        }
    }
}
