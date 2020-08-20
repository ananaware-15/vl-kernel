package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.tldb.ESIndexEnumType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.services.firehose.FirehoseClient;
import software.amazon.awssdk.services.firehose.model.PutRecordBatchResponse;
import software.amazon.awssdk.services.firehose.model.Record;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class ElasticSearchClientImpl implements ElasticSearchClient {

    private final RestClient elasticsearchRestClient;
    private final FirehoseClient firehoseClient;

    public ElasticSearchClientImpl(RestClient elasticsearchRestClient, FirehoseClient firehoseClient) {
        throw new UnsupportedOperationException("not yet implemented");
       // this.elasticsearchRestClient = elasticsearchRestClient;
       // this.firehoseClient = firehoseClient;
    }

    /**
     * @param indexType type of ES index to write to
     * @param payload   document content to be indexed
     * @return A Try {@link PutRecordBatchResponse} object containing the information
     *     returned by Amazon S3 for the newly created object.
     */
    public Try<PutRecordBatchResponse> index(ESIndexEnumType indexType, List<String> payload) {
        return Try.of(() -> {
            List<Record> records =
                    payload.stream().map(
                            jsonDoc -> Record
                                    .builder()
                                    .data(SdkBytes.fromUtf8String(jsonDoc))
                                    .build()).collect(Collectors.toList());


            return firehoseClient.putRecordBatch(builder -> builder
                    .deliveryStreamName(getIndexByType(indexType))
                    .records(records)
                    .build());

        });
    }

    /**
     * @param indexType type of ES index to write to
     * @param keys      document id to be retrieved
     * @return A Try {@link Response} object containing the information
     *     returned by Elasticsearch.
     */
    public Try<Response> get(ESIndexEnumType indexType, List<String> keys) {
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
     * @param indexType type of ES index to write to
     * @param keys      document id to be retrieved
     * @return A Try {@link Response} object containing the information
     *     returned by Elasticsearch.
     */
    public Try<Response> delete(ESIndexEnumType indexType, List<String> keys) {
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
     * @param indexType type of ES index to write to
     * @param queryTerms search terms
     * @return A Try {@link Response} object containing the information
     *     returned by Elasticsearch.
     */
    public Try<Response> search(ESIndexEnumType indexType, List<String> queryTerms) {
        return Try.of(() -> {
            String schemaName = "employee";
            JsonObject query = JsonObject.of(
                    Map.of("query", schemaName + ".\\*:(" + String.join(" OR ", queryTerms) + ")"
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

    private String getIndexByType(ESIndexEnumType indexType) {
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
