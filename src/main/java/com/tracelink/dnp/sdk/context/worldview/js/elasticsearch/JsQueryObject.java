package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;
import io.vertx.core.json.JsonObject;
import org.elasticsearch.common.unit.Fuzziness;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

public class JsQueryObject {
    private String schemaId;
    private String queryString;
    private String aggregationQuery;
    private int resultFrom;
    private int resultSize;
    private Map<QueryStringParamKey, Object> queryStringParams = new HashMap<>();

    /**
     * @param json the json  to be converted.
     * @return a QueryObject object.
     * @throws IOException IOException
     */
    public static QueryObject toQueryObject(JsonObject json) throws IOException {

        QueryObject.Builder builder = QueryObject.builder(json.getString("schemaId"),
                json.getString("queryString"));

        if (json.getJsonObject("queryStringParams") != null) {
            Map<String, Object> queryStringParams = json.getJsonObject("queryStringParams").getMap();
            for (Map.Entry<String, Object> entry : queryStringParams.entrySet()) {
                String key = entry.getKey();
                Object value = entry.getValue();

                // special cases
                if (QueryStringParamKey.valueOf(key).getClassName() == Float.class
                        && value instanceof Long) {
                    value = ((Long) value).floatValue();
                }
                if (QueryStringParamKey.valueOf(key) == QueryStringParamKey.FUZZINESS) {
                    Fuzziness fuzziness;
                    if (value.toString().startsWith("AUTO")) {
                        fuzziness = Fuzziness.build(value.toString());
                    } else {
                        fuzziness = Fuzziness.fromEdits(1);
                    }
                    value = fuzziness;
                }
                if (QueryStringParamKey.valueOf(key) == QueryStringParamKey.FIELDS) {
                    Map<String, Float> modifiedFields = new HashMap<>();
                    ((Map<String, Long>) value).forEach((fieldKey, longValue) -> {
                        float floatValue = longValue.floatValue();
                        modifiedFields.put(fieldKey, floatValue);
                    });
                    value = modifiedFields;
                }
                builder.addQueryStringParams(
                        QueryStringParamKey.valueOf(key),
                        QueryStringParamKey.valueOf(key).getClassName().cast(value));
            }
        }
        if (json.getString("aggregationQuery") != null) {
            builder.withAggregationQuery(json.getString("aggregationQuery"));
        }
        if (json.getInteger("resultFrom") != null) {
            builder.withResultFrom(json.getInteger("resultFrom"));
        }
        if (json.getInteger("resultSize") != null) {
            builder.withResultSize(json.getInteger("resultSize"));
        }
        return builder.build();
    }

    @JsProperty(type = String.class,
            name = "schemaId",
            description = "The schemaId")
    @JsonProperty("schemaId")
    public String getSchemaId() {
        return schemaId;
    }

    public JsQueryObject withSchemaId(String schemaId) {
        this.schemaId = schemaId;
        return this;
    }

    @JsProperty(type = String.class,
            name = "queryString",
            description = "The query string")
    @JsonProperty("queryString")
    public String getQueryString() {
        return queryString;
    }

    public JsQueryObject withQueryString(String queryString) {
        this.queryString = queryString;
        return this;
    }

    @JsProperty(type = String.class,
            name = "aggregationQuery",
            description = "The aggregation query")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("aggregationQuery")
    public String getAggregationQuery() {
        return aggregationQuery;
    }

    public JsQueryObject withAggregationQuery(String aggregationQuery) {
        this.aggregationQuery = aggregationQuery;
        return this;
    }

    @JsProperty(type = int.class,
            name = "resultFrom",
            description = "Result offset for pagination")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("resultFrom")
    public int getResultFrom() {
        return resultFrom;
    }

    public JsQueryObject withResultFrom(int resultFrom) {
        this.resultFrom = resultFrom;
        return this;
    }

    @JsProperty(type = int.class,
            name = "resultSize",
            description = "Result size for pagination")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("resultSize")
    public int getResultSize() {
        return resultSize;
    }

    public JsQueryObject withResultSize(int resultSize) {
        this.resultSize = resultSize;
        return this;
    }

    /**
     * Get setting parameters for Query String
     *
     * @return {@code Map<{@link QueryStringParamKey}, Object>}
     */
    @JsProperty(type = GenericTLObject.class,
            name = "queryStringParams",
            description = "Settings for query string query")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("queryStringParams")
    public Map<QueryStringParamKey, Object> getQueryStringParams() {
        Map<QueryStringParamKey, Object> modifiedQueryStringParams = new HashMap<>();
        queryStringParams.forEach((key, value) -> {
            if (key == QueryStringParamKey.FUZZINESS) {
                value = ((Fuzziness) value).asString();
            }
            modifiedQueryStringParams.put(key, value);
        });
        return modifiedQueryStringParams;
    }

    public JsQueryObject withQueryStringParams(Map<QueryStringParamKey, Object> queryStringParams) {
        this.queryStringParams = queryStringParams;
        return this;
    }
}
