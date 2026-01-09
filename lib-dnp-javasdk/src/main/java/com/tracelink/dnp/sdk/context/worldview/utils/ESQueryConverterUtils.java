package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.wv.utils.common.model.index.IndexMode;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.IndexDef;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Objects;
import java.util.List;
import java.util.Set;
import java.util.Map;
import java.util.Arrays;
import java.util.ArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Utility class for converting and processing Elasticsearch queries.
 */
public class ESQueryConverterUtils {

    public static final String TO = "TO";

    /**
     * Validates the parameters.
     *
     * @param clientSchemaManager  the client schema manager, must not be null
     * @param tlCustomizationCache the customization cache, must not be null
     * @param solutionId           the solution ID, must not be null or empty
     * @param tlRedisClient        the Redis client, must not be null
     * @throws NullPointerException if any of the required parameters are null
     */
    public static void validate(ClientSchemaManager clientSchemaManager,
                                 TLCustomizationCache tlCustomizationCache, String solutionId,
                                 TLRedisClient tlRedisClient) {
        Objects.requireNonNull(clientSchemaManager, "ClientSchemaManager must not be null.");
        Objects.requireNonNull(tlCustomizationCache, "TLCustomizationCache must not be null.");
        Objects.requireNonNull(solutionId, "Solution ID must not be null.");
        Objects.requireNonNull(tlRedisClient, "TLRedisClient must not be null.");
    }

    /**
     * Retrieves the appropriate schema based on the provided parameters and index subType values.
     *
     * @param clientSchemaManager  the client schema manager, used to retrieve schema definitions, must not be null
     * @param tlCustomizationCache the customization cache, used to handle schema customizations, must not be null
     * @param solutionId           the solution ID, representing the current solution, must not be null or empty
     * @param tlRedisClient        the Redis client, used for caching operations, must not be null
     * @param schemaId             the schema ID, identifying the schema to retrieve, must not be null or empty
     * @param indexSubTypeValues   the list of index sub-type values, used to determine schema variations, must not
     *                             be null
     * @param contextLogger contextLogger
     * @return the retrieved schema based on the provided parameters
     * @throws BadRequestException if the schema cannot be found
     * @throws Exception           if an unexpected error occurs during schema retrieval
     */
    public static Schema getSchema(ClientSchemaManager clientSchemaManager,
                                   TLCustomizationCache tlCustomizationCache,
                                   String solutionId, TLRedisClient tlRedisClient,
                                   String schemaId, List<String> indexSubTypeValues,
                                   ContextLogger contextLogger) throws Exception {
        if (indexSubTypeValues.size() == 1
                && !indexSubTypeValues.get(0).equals("\"\"")
                && !indexSubTypeValues.get(0).equals("null")) {
            String subType = indexSubTypeValues.get(0);
            loadCustomizationFromRedis(schemaId, subType, tlCustomizationCache,
                    solutionId, tlRedisClient, contextLogger);
            return getCustomizedSchema(clientSchemaManager, schemaId, subType, solutionId, contextLogger);
        } else {
            return getSchema(clientSchemaManager, schemaId, contextLogger);
        }
    }

    /**
     * Retrieves the schema based on the provided schema ID.
     *
     * @param clientSchemaManager the client schema manager
     * @param schemaId            the schema ID
     * @param contextLogger contextLogger
     * @return the schema based on the provided schema ID
     * @throws Exception if an unexpected error occurs during schema retrieval
     */
    public static Schema getSchema(ClientSchemaManager clientSchemaManager, String schemaId,
                                   ContextLogger contextLogger) throws Exception {
        contextLogger.debug("ESQueryConverterUtils.getSchema schemaId : " + schemaId);

        Schema schema = clientSchemaManager.getSchema(schemaId);
        if (schema == null) {
            String schemaIdWithJson = schemaId.endsWith(".json") ? schemaId : schemaId + ".json";
            schema = clientSchemaManager.getSchema(schemaIdWithJson);
        }

        if (schema == null) {
            throw new BadRequestException("Schema is not found. Schema Id: " + schemaId);
        }

        return schema;
    }

    /**
     * Retrieves a customized es schema based on the schemaId and subType.
     *
     * @param clientSchemaManager the client schema manager
     * @param schemaId            the schema ID
     * @param subType             the subtype
     * @param solutionId           the solution ID, representing the current solution
     * @param contextLogger contextLogger
     * @return the customized es schema based on the provided schema ID and sub-type
     * @throws Exception if an unexpected error occurs during schema retrieval
     */
    public static Schema getCustomizedSchema(ClientSchemaManager clientSchemaManager, String schemaId,
                                             String subType, String solutionId,
                                             ContextLogger contextLogger) throws Exception {
        String owningAppName = schemaId.split(":")[0];

        if (!StringUtils.isEmpty(subType)) {
            schemaId = solutionId + SchemaUtils.SUBTYPE_KEY_JOINER + owningAppName + ":" + subType;
        }

        return getSchema(clientSchemaManager, schemaId, contextLogger);
    }


    /**
     * Loads customization data for ES Schema from Redis for a given schema ID and subType.
     *
     * @param schemaId             the schema ID to load customization for.
     * @param subType              the subtype to load customization for.
     * @param tlCustomizationCache the customization cache, used to store and retrieve customizations
     * @param solutionId           the solution ID, representing the current solution.
     * @param tlRedisClient        the Redis client, used to interact with Redis.
     * @param contextLogger        the context logger, used for logging during the operation.
     * @throws BadRequestException if the customization data cannot be retrieved from Redis or the schema ID
     */
    public static void loadCustomizationFromRedis(String schemaId,
                                                   String subType,
                                                   TLCustomizationCache tlCustomizationCache,
                                                   String solutionId,
                                                   TLRedisClient tlRedisClient,
                                                   ContextLogger contextLogger) throws BadRequestException {
        try {
            tlCustomizationCache.getCustomizationFromRedisWithSubType(solutionId, List.of(Pair.of(schemaId, subType)),
                    tlRedisClient, contextLogger).blockingGet();
        } catch (RuntimeException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof BadRequestException) {
                throw (BadRequestException) cause;
            } else {
                throw ex;
            }
        }
    }

    /**
     * Constructs an OpenSearch query string query from the given input query string and index map.
     *
     * @param inputQueryStringQuery       the original Lucene query string to be converted
     * @param indexMap                    a map of index definitions used to resolve field indexes
     * @param multiFieldSearchFieldName   the name of the field used for multi-field searches
     * @param fieldsWithMultipleIndexes   a set of field names that have multiple indexes
     * @param contextLogger contextLogger
     * @return the constructed OpenSearch query string, or {@code null} if the input query is a wildcard
     * @throws BadRequestException if the input query is invalid or cannot be processed
     */
    public static String constructESQueryStringQuery(String inputQueryStringQuery, Map<String, IndexDef> indexMap,
                                                     String multiFieldSearchFieldName,
                                                     Set<String> fieldsWithMultipleIndexes,
                                                     ContextLogger contextLogger)
            throws BadRequestException {

        contextLogger.debug("ESQueryConverterUtils.constructESQueryStringQuery Query String Query (Original): "
                + inputQueryStringQuery);

        // handles case where only * is part of the query
        if (!Objects.isNull(inputQueryStringQuery) && inputQueryStringQuery.equals("*")) {
            return null;
        }

        return buildESQueryStringQuery(inputQueryStringQuery, indexMap, multiFieldSearchFieldName,
                fieldsWithMultipleIndexes, contextLogger);

    }

    /**
     * Builds an OpenSearch query string query from the provided input query string and index map.
     *
     * @param inputQueryStringQuery       the original Lucene query string to be converted
     * @param indexMap                    a map of index definitions used to resolve field paths
     * @param multiFieldSearchFieldName   the name of the field used for multi-field searches
     * @param fieldsWithMultipleIndexes   a set of field names that have multiple indexes
     * @param contextLogger contextLogger
     * @return the constructed OpenSearch query string, fully transformed and ready for execution
     * @throws BadRequestException if an unsupported index type is encountered or a field is not found in the index map
     */
    public static String buildESQueryStringQuery(String inputQueryStringQuery, Map<String, IndexDef> indexMap,
                                                 String multiFieldSearchFieldName,
                                                 Set<String> fieldsWithMultipleIndexes,
                                                 ContextLogger contextLogger)
            throws BadRequestException {
        if (inputQueryStringQuery == null || inputQueryStringQuery.isEmpty()) {
            return null;
        }
        Pattern pattern = Pattern.compile("([^\\s:()]+):(\"(?:[^\"]|\\\\\")*\"|\\([^)]*\\)|[^()\\s]+(?::[^()\\s]+)*)");
        Matcher matcher = pattern.matcher(inputQueryStringQuery);

        StringBuilder sb = new StringBuilder();
        while (matcher.find()) {
            String fieldName = matcher.group(1);
            String fieldValue = matcher.group(2);

            if (!indexMap.containsKey(fieldName)) {
                throw new BadRequestException("Index field is not found. Index field name: " + fieldName);
            }

            IndexDef indexDef = indexMap.get(fieldName);
            if (indexDef != null
                    && (indexDef.getIndexMode() == IndexMode.ELASTICSEARCH_STORED_FIELDS
                            || indexDef.getIndexMode() == IndexMode.VECTORDB_STORED_FIELDS)) {
                throw new BadRequestException("Error in QueryStringQuery: " + indexDef.getIndexMode() + " index "
                        + "type is not supported. Index-field: " + fieldName);
            }

            if (indexDef != null && !indexDef.getFields().isEmpty()) {
                String fieldPath = indexDef.getFields().get(0);
                String fieldSuffix = fieldsWithMultipleIndexes.contains(fieldPath)
                        && indexDef.getIndexMode() == IndexMode.ELASTICSEARCH_KEYWORD ? ".keyword" : "";

                fieldPath = fieldPath.replaceAll("/\\*/", "/");
                fieldPath = normalizeComplexRFTFieldPath(fieldPath);
                String convertedFieldPath = fieldPath.replaceFirst("^/", "").replace("/", ".");
                convertedFieldPath = convertedFieldPath.replace(":", "\\\\\\:") + fieldSuffix;
                fieldValue =  fieldValue == null ? "" : fieldValue.replace(":", "\\\\:");
                contextLogger.debug("ESQueryConverterUtils. prepareFinalQueryStringQuery convertedFieldPath:"
                        + convertedFieldPath);
                matcher.appendReplacement(sb, convertedFieldPath + ":" + fieldValue);
            }
        }
        matcher.appendTail(sb);

        String modifiedQueryStringQuery = sb.toString();
        contextLogger.debug("ESQueryConverterUtils.prepareFinalQueryStringQuery Query String Query Level 1:"
                + modifiedQueryStringQuery);
        String finalQueryStringQuery = handleMultiFieldSearchTerms(modifiedQueryStringQuery,
                multiFieldSearchFieldName);
        contextLogger.debug("ESQueryConverterUtils.prepareFinalQueryStringQuery Query String Query Level 2:"
                + finalQueryStringQuery);
        return finalQueryStringQuery;
    }

    private static String handleMultiFieldSearchTerms(String modifiedQueryString, String multiFieldSearchFieldName)
            throws BadRequestException {
        String[] tokens = splitQueryString(modifiedQueryString);
        StringBuilder result = new StringBuilder();

        multiFieldSearchFieldName = escapeFieldName(multiFieldSearchFieldName);
        boolean insideRangeQuery = false;
        String prevTrimmedToken = null;

        for (String token : tokens) {
            String trimmedToken = token.trim();

            if (trimmedToken.isEmpty()) {
                continue;
            }

            insideRangeQuery = insideRangeQuery && isContinuationOfRangeQuery(trimmedToken, prevTrimmedToken);

            if (isStartOfRangeQuery(trimmedToken)) {
                insideRangeQuery = true;
                result.append(trimmedToken).append(" ");
            } else if (insideRangeQuery) {
                result.append(trimmedToken).append(" ");
                if (TO.equals(prevTrimmedToken) && !trimmedToken.endsWith("]")) {
                    throw new BadRequestException("incomplete range query");
                }

                if (TO.equals(prevTrimmedToken) && trimmedToken.endsWith("]")) {
                    insideRangeQuery = false;
                }
            } else if (isStandaloneSearchTerm(trimmedToken)) {
                result.append(multiFieldSearchFieldName).append(":").append(trimmedToken).append(" ");
            } else {
                result.append(trimmedToken).append(" ");
            }

            prevTrimmedToken = trimmedToken;
        }

        return result.toString().trim();
    }

    public static String[] splitQueryString(String queryString) {
        return queryString.split("\\s+(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
    }

    public static String escapeFieldName(String fieldName) {
        return fieldName.replace(":", "\\:");
    }

    public static boolean isContinuationOfRangeQuery(String currentToken, String previousToken) {
        return TO.equals(currentToken) || TO.equals(previousToken);
    }

    /**
     * @param token token
     * @return boolean indicating if the current token is the start of a range query
     */
    public static boolean isStartOfRangeQuery(String token) {
        String[] split = token.split(":");
        return token.contains("[") && isFieldWithColon(token)
                && token.split(":")[split.length - 1].startsWith("[");
    }

    public static boolean isStandaloneSearchTerm(String token) {
        return !isFieldWithColon(token) && !isLogicalOperator(token);
    }

    public static boolean isLogicalOperator(String token) {
        return Arrays.asList("and", "or", "not").contains(token.toLowerCase());
    }

    // To check if the token is a field with a colon followed by a value or quoted value
    public static boolean isFieldWithColon(String token) {
        // Matches a pattern with a colon and either a value or a quoted value after the colon
        return token.matches(".+:.+");
    }

    /**
     * Converts the includeFields based on the specified transformation rules:
     * - If an entry starts with "data/", the first occurrence is replaced with "schemaId.".
     * - All remaining "/" are replaced with "." in the resulting string.
     *
     * @param includeFields the input containing includeFields as an array.
     * @param schemaId      the schema ID to be used in the transformation.
     * @return a String array of transformed includeFields or an empty array if input is null or empty.
     */
    public static String[] constructESIncludeFields(String[] includeFields, String schemaId) {
        if (includeFields == null || includeFields.length == 0) {
            return new String[0]; // Return an empty array if includeFields is null or empty
        }

        return Arrays.stream(includeFields)
                .map(field -> {
                    if (field.startsWith("data/")) {
                        // Replace the first "data" with "schemaId" and all "/" with "."
                        return field.replaceFirst("data", schemaId).replace("/", ".");
                    }
                    // Replace all "/" with "." for fields that do not start with "data/"
                    return field.replace("/", ".");
                })
                .toArray(String[]::new);
    }

    /**
     * Identifies the subtype values present in the provided query string.
     *
     * @param queryString the query string from which to extract index subtypes.
     * @return a list of identified index subtype values; if no subtypes are found, the list will be empty
     * @throws NullPointerException if the query string is null
     */
    public static List<String> identifySubTypeValuesFromQuery(String queryString) {
        List<String> indexSubTypeValues = new ArrayList<>();
        Pattern pattern = Pattern.compile("index-subType:([^\\s:()]+)?");
        Matcher matcher = pattern.matcher(queryString);

        while (matcher.find()) {
            String fieldValue = matcher.group(1);
            if (fieldValue != null) {
                indexSubTypeValues.add(fieldValue);
            }
        }

        return indexSubTypeValues;
    }

    /**
     * Transforms the given field path by appending a fixed suffix
     * "TracelinkComplexRFTDataProperties" to the last field name segment before '#',
     * and replacing the '#' with a '/'.
     *
     * Example:
     * Input:  /path/to/document#fileSize
     * Output: /path/to/documentTracelinkComplexRFTDataProperties/fileSize
     *
     * This transformation is applied only if the path contains at least two slashes
     * and the last segment contains exactly one '#' character.
     *
     * @param fieldPath the original field path
     * @return the transformed field path if it matches the criteria; otherwise, the original field path
     */
    public static String normalizeComplexRFTFieldPath(String fieldPath) {
        if (StringUtils.countMatches(fieldPath, "/") >= 2) {
            int lastSlashIdx = fieldPath.lastIndexOf('/');
            String fieldName = fieldPath.substring(lastSlashIdx + 1); // e.g., document#fileSize

            // Check if it's a complex RFT field (contains exactly one '#')
            if (StringUtils.countMatches(fieldName, "#") == 1) {
                String[] parts = fieldName.split("#", 2); // [document, fileSize]
                String transformedSegment = parts[0] + "TracelinkComplexRFTDataProperties/" + parts[1];
                return fieldPath.substring(0, lastSlashIdx + 1) + transformedSegment;
            }
        }
        return fieldPath;
    }
}
