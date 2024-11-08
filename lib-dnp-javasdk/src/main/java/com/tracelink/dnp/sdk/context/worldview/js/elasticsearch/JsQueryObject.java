package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESLogicalOperatorEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.Query;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryStringParamKey;
import com.tracelink.dnp.api.context.worldview.elasticsearch.TypeAheadQuery;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.vertx.core.json.JsonObject;
import org.elasticsearch.common.unit.Fuzziness;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.stream.Collectors;

@JsClass(displayName = "ESQuery", description = "Elasticsearch query")
public class JsQueryObject {
    public static final String EMPTY_QUERY_STRING_QUERY = "";
    public static final String QUERY = "query";
    private String schemaId;
    private String queryStringQuery;
    private JsonObject nestedQuery;
    private String logicalOperator;
    private Map<String, String> nestedQueries = new HashMap<>();
    private String aggregationQuery;
    private String sortingQuery;
    private Object[] searchAfter;
    private int resultFrom;
    private int resultSize;
    private Map<QueryStringParamKey, Object> queryStringParams = new HashMap<>();
    private String[] includeFields;
    private String[] excludeFields;
    static final String QUERYSTRINGQUERY = "queryStringQuery";
    static final String NESTEDQUERIES = "nestedQueries";
    static final String SCHEMAIDS = "schemaIds";
    static final String SCHEMAID = "schemaId";

    private static void stripNulls(JsonNode node) {
        Iterator<JsonNode> it = node.iterator();
        while (it.hasNext()) {
            JsonNode child = it.next();
            if (child.isNull() || (child.isObject() && child.size() == 0)) {
                it.remove();
            } else {
                stripNulls(child);
            }
        }
    }

    /**
     * @param json the json  to be converted.
     * @return a QueryObject object.
     * @throws BadRequestException BadRequestException
     */
    public static QueryObject toQueryObject(TLJsonObject json) throws BadRequestException {

        JsonNode payLoadJson;
        try {
            payLoadJson = JsonUtils.fromString(json.toString());
        } catch (Exception e) {
            throw new BadRequestException("QueryObject payload is a invalid json");
        }
        try {
            payLoadJson = JsonUtils.fromString(json.toString());
            stripNulls(payLoadJson);
            json = TLJsonObject.tlFromJson(payLoadJson.toString()).get();
        } catch (Exception e) {
            throw new BadRequestException("QueryObject payload is a invalid json", e);
        }
        var payloadMismatchDataTypeMessages = JsonUtils
                .getInvalidAttributeMessages(QueryObject.class, payLoadJson);

        if (payloadMismatchDataTypeMessages.size() > 0) {
            throw new BadRequestException("QueryObject has following data types mismatch: "
                    + payloadMismatchDataTypeMessages);
        }
        if (json.containsKey(SCHEMAID) && json.containsKey(SCHEMAIDS)) {
            throw new BadRequestException("Please use schemaIds. For querying a single schema,"
                    + " please use schemaIds with a single item array as the value");
        }
        if (!json.containsKey(SCHEMAID) && !json.containsKey(SCHEMAIDS)) {
            throw new BadRequestException("SchemaIds/SchemaId cannot be null/empty");
        }
        if (json.containsKey(SCHEMAIDS) && (json.containsKey(QUERYSTRINGQUERY) || json.containsKey(NESTEDQUERIES))) {
            throw new BadRequestException("When using schemaIds, please use "
                    + "nestedQuery/queryStringQuery inside a queryObject.query field");
        }
        if (json.containsKey(SCHEMAID) && ("".equals(json.getString(SCHEMAID).trim())
                || json.getValue(SCHEMAID) == null)) {
            throw new BadRequestException("SchemaId cannot be empty");
        }
        QueryObject.Builder builder;
        if (json.containsKey(QUERY)
                && (json.containsKey(QUERYSTRINGQUERY) || json.containsKey(NESTEDQUERIES))) {
            throw new BadRequestException("Either Query OR QueryStringQuery / NestedQueries can be exist.");
        } else if (json.containsKey(QUERYSTRINGQUERY) && json.containsKey(NESTEDQUERIES)) {
            builder = QueryObject.builder(json.getString(SCHEMAID),
                    json.getString(QUERYSTRINGQUERY),
                    json.getJsonObject(NESTEDQUERIES)
                            .getMap()
                            .entrySet()
                            .stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, e -> (String)e.getValue())));
        } else if (json.containsKey(QUERYSTRINGQUERY) && !json.containsKey(NESTEDQUERIES)) {
            builder = QueryObject.builder(json.getString(SCHEMAID), json.getString("queryStringQuery"));
        } else if (!json.containsKey(QUERYSTRINGQUERY) && json.containsKey(NESTEDQUERIES)) {
            builder = QueryObject.builder(json.getString(SCHEMAID),
                    json.getJsonObject(NESTEDQUERIES)
                            .getMap()
                            .entrySet()
                            .stream()
                            .collect(Collectors.toMap(Map.Entry::getKey, e -> (String)e.getValue())));
        } else {
            if (json.containsKey(SCHEMAIDS)) {
                String[] schemaIds = new String[json.getJsonArray(SCHEMAIDS).size()];
                for (var i = 0; i < schemaIds.length; i++) {
                    schemaIds[i] = json.getJsonArray(SCHEMAIDS).getString(i);
                }
                builder = QueryObject.builder(schemaIds);
            } else {
                builder = QueryObject.builder(json.getString(SCHEMAID), EMPTY_QUERY_STRING_QUERY);
            }
        }

        // If Query section is present
        if (json.containsKey(QUERY)) {
            String logicalOperator = json.getJsonObject(QUERY).getString("logicalOperator");
            // Validate the logicalOperator
            if (logicalOperator == null || isValidLogicalOperator(logicalOperator)) {
                // Need to parse JSON Object to POJO
                try {
                    ObjectMapper mapper = Json.IMPL.getMapper();
                    Query query = mapper.readValue(json.getJsonObject(QUERY).toString(), Query.class);
                    builder.withQuery(query);
                } catch (JsonProcessingException e) {
                    throw new BadRequestException("Invalid JSON format in query parameter", e);
                }
            } else {
                throw new BadRequestException("Invalid logicalOperator specified in query parameter. Allowed values "
                        + "are " + Arrays.toString(ESLogicalOperatorEnum.values()) + " (in capital letters) only.");
            }
        }

        // If Type Ahead Query is exist in request
        if (json.containsKey("typeAheadQuery")) {
            // Need to parse JSON Object to POJO
            try {
                ObjectMapper mapper = Json.IMPL.getMapper();
                TypeAheadQuery typeAheadQuery = mapper.readValue(json.getJsonObject("typeAheadQuery").toString(),
                        TypeAheadQuery.class);
                builder.withTypeAheadQuery(typeAheadQuery);
            } catch (JsonProcessingException e) {
                throw new BadRequestException("Invalid JSON format in typeAheadQuery parameter", e);
            }
        }


        if (json.getJsonObject("queryStringParams") != null) {
            Map<String, Object> queryStringParams = json.getJsonObject("queryStringParams").getMap();
            for (Map.Entry<String, Object> entry : queryStringParams.entrySet()) {
                String key = entry.getKey();
                Object value = entry.getValue();

                // special cases
                if (QueryStringParamKey.valueOf(key).getClassName() == Float.class) {
                    if (value instanceof Long) {
                        value = ((Long) value).floatValue();
                    } else if (value instanceof Integer) {
                        value = ((Integer) value).floatValue();
                    } else if (value instanceof Double) {
                        value = ((Double) value).floatValue();
                    }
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
                    ((Map<String, Object>) value).forEach((fieldKey, fieldValue) -> {
                        float floatValue;
                        if (fieldValue instanceof Long) {
                            floatValue = ((Long) fieldValue).floatValue();
                        } else if (fieldValue instanceof Integer) {
                            floatValue = ((Integer) fieldValue).floatValue();
                        } else if (fieldValue instanceof Double) {
                            floatValue = ((Double) fieldValue).floatValue();
                        } else {
                            floatValue = (Float) fieldValue;
                        }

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
        if (json.getString("sortingQuery") != null) {
            builder.withSortingQuery(json.getString("sortingQuery"));
        }
        if (json.getInteger("resultFrom") != null) {
            builder.withResultFrom(json.getInteger("resultFrom"));
        }
        if (json.getInteger("resultSize") != null) {
            builder.withResultSize(json.getInteger("resultSize"));
        }
        if (json.getJsonArray("searchAfter") != null) {
            builder.withSearchAfter(json.getJsonArray("searchAfter").getList().toArray());
        }
        if (json.getJsonArray("includeFields") != null) {
            var includeFields = Arrays.stream(json.getJsonArray("includeFields").getList().toArray())
                    .toArray(String[]::new);
            builder.withIncludeFields(includeFields);
        }
        if (json.getJsonArray("excludeFields") != null) {
            var excludeFields = Arrays.stream(json.getJsonArray("excludeFields").getList().toArray())
                    .toArray(String[]::new);
            builder.withExcludeFields(excludeFields);
        }

        return builder.build();
    }

    /**
     * Checks if a given string represents a valid {@link ESLogicalOperatorEnum} enum value.
     *
     * @param logicalOperator the string to check
     * @return true if the string is a valid ESLogicalOperatorEnum enum value, false otherwise
     */
    public static boolean isValidLogicalOperator(String logicalOperator) {
        try {
            ESLogicalOperatorEnum.valueOf(logicalOperator);
            return true;
        } catch (IllegalArgumentException ex) {
            return false;
        }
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
            name = "queryStringQuery",
            description = "The query string query")
    @JsonProperty("queryStringQuery")
    public String getQueryStringQuery() {
        return queryStringQuery;
    }

    public JsQueryObject withQueryStringQuery(String queryStringQuery) {
        this.queryStringQuery = queryStringQuery;
        return this;
    }

    /**
     * Get nested queries in key-value format of path and query
     *
     * @return {@code Map<String, String>}
     */
    @JsProperty(type = GenericTLObject.class,
            name = "nestedQueries",
            description = "Nested queries represented by key value pair of path and query")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("nestedQueries")
    public Map<String, String> getNestedQueries() {
        return nestedQueries;
    }

    public JsQueryObject withNestedQueries(Map<String, String> nestedQueries) {
        this.nestedQueries = nestedQueries;
        return this;
    }

    /**
     * Get nested query represented by stringified json
     *
     * @return {@code JsonObject}
     */
    @JsProperty(type = GenericTLObject.class,
                name = "nestedQuery",
                description = "Nested query represented by stringified json")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("nestedQuery")
    public JsonObject getNestedQuery() {
        return nestedQuery;
    }

    public JsQueryObject withNestedQuery(JsonObject nestedQuery) {
        this.nestedQuery = nestedQuery;
        return this;
    }

    /**
     * Get logical operator
     *
     * @return {@code String}
     */
    @JsProperty(type = GenericTLObject.class,
                name = "logicalOperator",
                description = "logicalOperator (AND/OR)")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("logicalOperator")
    public String getlogicalOperator() {
        return logicalOperator;
    }

    public JsQueryObject withLogicalOperator(String logicalOperator) {
        this.logicalOperator = logicalOperator;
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

    @JsProperty(type = String.class,
            name = "sortingQuery",
            description = "The sorting query")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("sortingQuery")
    public String getSortingQuery() {
        return sortingQuery;
    }

    public JsQueryObject withSortingQuery(String sortingQuery) {
        this.sortingQuery = sortingQuery;
        return this;
    }

    @JsProperty(type = GenericTLObject.class,
            name = "searchAfter",
            description = "search after parameters")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("searchAfter")
    public Object[] getSearchAfter() {
        return searchAfter;
    }

    public JsQueryObject withSearchAfter(Object[] searchAfter) {
        this.searchAfter = searchAfter;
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

    @JsProperty(type = String.class,
            isArray = true,
            name = "includeFields",
            description = "Fields included in the source")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("includeFields")
    public String[] getIncludeFields() {
        return includeFields;
    }

    public JsQueryObject withIncludeFields(String[] includeFields) {
        this.includeFields = includeFields;
        return this;
    }

    @JsProperty(type = String.class,
            isArray = true,
            name = "excludeFields",
            description = "Fields excluded from the source")
    @JsonInclude(JsonInclude.Include.NON_DEFAULT)
    @JsonProperty("excludeFields")
    public String[] getExcludeFields() {
        return excludeFields;
    }

    public JsQueryObject withExcludeFields(String[] excludeFields) {
        this.excludeFields = excludeFields;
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
