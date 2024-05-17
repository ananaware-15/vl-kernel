package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.QueryObject;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.BaseElasticsearchClient;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchActionType;
import com.tracelink.dnp.sdk.exceptions.ElasticsearchInitializationException;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.indices.GetIndexTemplatesRequest;
import org.elasticsearch.client.indices.GetIndexTemplatesResponse;
import org.elasticsearch.client.indices.GetMappingsRequest;
import org.elasticsearch.client.indices.IndexTemplatesExistRequest;
import org.elasticsearch.client.indices.PutIndexTemplateRequest;
import org.elasticsearch.client.indices.PutMappingRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.common.xcontent.XContentFactory;
import org.elasticsearch.common.xcontent.XContentType;

import java.io.File;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.List;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;


public class ElasticsearchUtils {

    /**
     * Load Elasticsearch mapping from schema repo or local path into Elasticsearch server
     *
     * @param restHighLevelClient   Elasticsearch Java REST High Level Client
     * @param vertx                 vertx instance
     * @param appName               Application name
     * @param contextLogger         contextLogger
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      Vertx vertx,
                                                                      String appName,
                                                                      ContextLogger contextLogger) {
        return getElasticsearchMapping(vertx, appName, contextLogger).stream()
                .flatMap(mapping -> {
                    contextLogger.info("usharma mapping from repo {}", mapping);
                    return Arrays.stream(ESIndexTypeEnum.values()).distinct()
                            .map(type -> makeMappingRequest(type, mapping, restHighLevelClient, contextLogger));
                })
                .collect(Collectors.toList());

    }

    /**
     * Load Elasticsearch mapping using Esmapping input
     *
     * @param restHighLevelClient   Elasticsearch Java REST High Level Client
     * @param contextLogger         contextLogger
     * @param newEsMappings         Esmapping to load
     * @return Responses for mapping loading operations {@code List<{@link AcknowledgedResponse}>}
     */
    public static List<AcknowledgedResponse> loadElasticsearchMapping(RestHighLevelClient restHighLevelClient,
                                                                      ContextLogger contextLogger,
                                                                      List<String> newEsMappings) {

        return newEsMappings.stream()
                .flatMap(mapping -> {
                    contextLogger.info("usharma mapping by change {}", mapping);
                    return Arrays.stream(ESIndexTypeEnum.values()).distinct()
                            .map(type -> makeMappingRequest(type, mapping, restHighLevelClient, contextLogger));
                })
                .collect(Collectors.toList());

    }

    /**
     * Get Elasticsearch mappings from both SchemaRepo and elasticsearch/mappings if exists
     *
     * @param vertx            Vertx instance
     * @param appName          Application name
     * @param contextLogger    contextLogger
     * @return List of elasticsearch mapping files content
     */
    public static List<String> getElasticsearchMapping(Vertx vertx, String appName, ContextLogger contextLogger) {
        List<String> esMapping = SchemasRepo.getInstance(vertx, contextLogger)
                .getESMappingsForApp(appName);

        // disable indexing fields not yet specified in the mapping
        esMapping.add("{\"dynamic\": \"strict\"}");
        return esMapping;
    }

    /**
     * Retrieves the Elasticsearch mapping stored field set for a given schema Id, subTypeName and application name.
     *
     * @param appName       The Name of the application
     * @param baseSchemaId  schemaId sent in the request
     * @param solutionId    solutionId from the application running on this kernel
     * @param subTypeName   Subtype sent in the request
     * @param contextLogger Instance to log messages
     * @param rcl Redis Client to query SMDM Customization Table
     * @param indexType The index type for which this ES request is being processed.
     * @param restHighLevelClient ES client to later push the mapping to opensearch.
     * @return a {@code Maybe} object representing the stored field set for the mapping, or an empty
     */
    public static Maybe<Set<Pair<String, Boolean>>> getESMappingFieldSet(String appName, String baseSchemaId,
                                                                String subTypeName, String solutionId,
                                                                ContextLogger contextLogger,
                                                                Single<TLRedisClient> rcl,
                                                                ESIndexTypeEnum indexType,
                                                                RestHighLevelClient restHighLevelClient) {
        return ElasticsearchMappingCache.getElasticsearchMappingCacheEntry(appName, baseSchemaId,
                subTypeName, solutionId, contextLogger, rcl, indexType, restHighLevelClient)
                .map(localCacheEntry -> localCacheEntry.getMappingFieldsSet());
    }


    /***
     * This method will push the mapping to the specified indextype in opensearch. Then check if template exists
     * for that particular index and updates the mapping in the template too.
     * @param type Index to which the mapping should be pushed.
     * @param mapping The ES Mapping to be pushed.
     * @param restHighLevelClient The ES Client used to push the mapping.
     * @param contextLogger Logger.
     * @return Response.
     */
    public static AcknowledgedResponse makeMappingRequest(ESIndexTypeEnum type,
                                                           String mapping,
                                                           RestHighLevelClient restHighLevelClient,
                                                           ContextLogger contextLogger) {
        return Try.of(() -> {
            PutMappingRequest request = new PutMappingRequest(BaseElasticsearchClient
                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            request.source(mapping, XContentType.JSON);
            var response = restHighLevelClient.indices().putMapping(request, RequestOptions.DEFAULT);

            GetMappingsRequest getMappingsRequest = new GetMappingsRequest()
                    .indices(BaseElasticsearchClient
                            .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.WRITE));
            var getMappingsResponse = restHighLevelClient.indices()
                    .getMapping(getMappingsRequest, RequestOptions.DEFAULT);
            var mappingMetadata = getMappingsResponse.mappings().values().stream().findFirst().get();
            var mappingFromServer = mappingMetadata.getSourceAsMap();

            var indexTemplate = BaseElasticsearchClient.getIndexByType(type) + "_template";
            IndexTemplatesExistRequest indexTemplatesExistRequest =
                    new IndexTemplatesExistRequest(indexTemplate);
            boolean indexTemplateExists = restHighLevelClient.indices().existsTemplate(indexTemplatesExistRequest,
                    RequestOptions.DEFAULT);

            if (indexTemplateExists) {
                GetIndexTemplatesRequest getIndexTemplatesRequest = new GetIndexTemplatesRequest(indexTemplate);
                GetIndexTemplatesResponse getTemplatesResponse = restHighLevelClient
                        .indices()
                        .getIndexTemplate(getIndexTemplatesRequest, RequestOptions.DEFAULT);

                if (getTemplatesResponse.getIndexTemplates().size() == 1) {
                    var templateFromServer = getTemplatesResponse.getIndexTemplates().get(0);
                    var aliasesFromServer = templateFromServer.aliases()
                            .get(BaseElasticsearchClient
                                    .getIndexAliasByTypeAndAction(type, ElasticsearchActionType.READ))
                            .toXContent(XContentFactory.jsonBuilder().startObject(), AliasMetadata.EMPTY_PARAMS)
                            .endObject();

                    PutIndexTemplateRequest putIndexTemplateRequest = new PutIndexTemplateRequest(indexTemplate);
                    putIndexTemplateRequest.settings(templateFromServer.settings());
                    putIndexTemplateRequest.patterns(templateFromServer.patterns());
                    putIndexTemplateRequest.aliases(aliasesFromServer);
                    putIndexTemplateRequest.mapping(mappingFromServer);
                    response = restHighLevelClient
                            .indices()
                            .putTemplate(putIndexTemplateRequest, RequestOptions.DEFAULT);

                }
            }
            return response;
        }).getOrElseGet(ex -> {
            contextLogger.error("Exception thrown when writing Elasticsearch mapping " + mapping, ex);
            throw new ElasticsearchInitializationException("Cannot initialize Elasticsearch mappings", ex);
        });
    }

    /**
     * Load files from a directory into a list of Pair of Strings. Left is the file name and Right is the file content
     *
     * @param directoryPath Path to the directory
     * @param contextLogger contextLogger
     * @return {@code Try<List<Pair<String, String>>>}
     */
    public static Try<List<Pair<String, String>>> loadFilesInDirectory(String directoryPath,
                                                                       ContextLogger contextLogger) {
        return Try.of(() -> {
            File jarFile = new File(ElasticsearchUtils.class
                    .getProtectionDomain()
                    .getCodeSource()
                    .getLocation()
                    .getPath());

            List<String> fileNames = new ArrayList<>();
            if (jarFile.isFile()) {  // Run with JAR file
                JarFile jar = new JarFile(jarFile);
                Enumeration<JarEntry> entries = jar.entries(); //gives ALL entries in jar
                while (entries.hasMoreElements()) {
                    String name = entries.nextElement().getName();
                    if (name.startsWith(directoryPath.replaceAll("^/+", "") + "/")
                            && name.endsWith(".json")) { //filter according to the path
                        fileNames.add(name.substring(name.lastIndexOf("/") + 1));
                    }
                }
                jar.close();
            } else {
                try (InputStream resourceStream = ElasticsearchUtils.class
                        .getResourceAsStream(directoryPath)) {
                    fileNames = IOUtils.readLines(resourceStream, Charset.defaultCharset());
                }
            }

            return fileNames
                    .stream()
                    .map(fileName ->
                            Try.of(() -> {
                                String fileContent = IOUtils.toString(
                                        ElasticsearchUtils.class
                                                .getResourceAsStream(directoryPath + "/" + fileName),
                                        Charset.defaultCharset());
                                return Pair.of(fileName, fileContent);
                            }).getOrElseGet(ex -> {
                                contextLogger.error("Exception thrown when loading file "
                                        + fileName, ex);
                                throw new ElasticsearchInitializationException(
                                        "Cannot load Elasticsearch schemas or mappings");
                            })
                    )
                    .collect(Collectors.toList());
        });
    }

    /**
     * This will remove the prefix like PN_ext_subTypeNAme from custom attributes provided in queryObject
     * from the provided source from search response
     *
     * @param source source String from search response
     * @return modified source string
     */
    public static String revertCustomAttributeSubstitution(String source) {
        String regex = "\"((?:\\w|-)+_)(ext_+[\\w-]+)\"\\s*:";
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(source);
        while (matcher.find()) {
            source = source.replace(matcher.group(),"\"" + matcher.group()
                    .substring(matcher.group().lastIndexOf("ext_")));
        }
        return source;
    }

    /**
     * It adds PN_ext_subTYpe prefix to custom attribute provided in queryObject
     *
     * @param logger The logger to record any errors or important information.
     * @param   pnToSubstitute PN to substitute
     * @param   subTypeNameToSubstitute subType to substitute
     * @param  query query
     * @return updatedQuery
     * @throws InternalServerErrorException If there is an internal server error.
     */
    public static String performCommonCustomAttributeSubstitution(ContextLogger logger,
                                                                  String pnToSubstitute,
                                                                  String subTypeNameToSubstitute,
                                                                  String query) {

        logger.debug("OS_SUBTYPE: Query - Before Substitution {}", query);

        //Use regex if processNetworkId is null or empty.
        if (StringUtils.isEmpty(pnToSubstitute)) {
            logger.debug("Process network id in DNP Header was empty. "
                    + " Using regex \\* as a substitution in any present custom attributes");
            pnToSubstitute = "\\*";
        }
        String finalProcessNetworkIdToSubstitute = pnToSubstitute;

        /***
         * Regex Explanation:
         * a. For QsQ:
         *            To Avoid matching subType value: Regex starts with a .(Dot).
         *            Example: It shouldn't match subType: ext_aValidSubtype.
         * b. For QsQ/Nested:
         *            To Avoid matching custom type def name: Regex ends with :(Colon).
         *            (A slight exception for this is point c below).
         *            Example: It shouldn't match baseType.ext_customTypeDef.baseAttribute.
         * c. For keyword/normalized:
         *            Allow for an optional keyword/normalized to follow custom attribute name.
         *            Example: It should match baseType.ext_cust.keyword and baseType.ext_cust.normalized
         *            But not baseType.ext_cust.someAttr
         * d. For Sorting(nested path)/Aggregation(field):
         *            Allow matches for attr ending with "(Double Quote).
         */
        String customAttributeRegex = "\\.{1}(ext_){1}[\\w\\d]+([.]{1}(keyword|normalized){1})*[\\s]*[:\"]{1}";
        Pattern pattern = Pattern.compile(customAttributeRegex);
        Matcher matcher = pattern.matcher(query);

        while (matcher.find()) {
            String matchedString = matcher.group();
            String prefixDotRemovedMatch = matchedString
                    .substring(1);


            String attributeToSubstitute = finalProcessNetworkIdToSubstitute
                    + "_"
                    + subTypeNameToSubstitute.replace("\"", "")
                    + "_"
                    + prefixDotRemovedMatch;

            /***
             * The query.replace is done on 'matchedString' (not on prefixDotRemovedMatch), since
             * the dot (.) at start of 'matchedString' protects us from scenario where we'd have
             * ext_custAttr:34 OR ext_custAttr:35 in Query String Query.
             */
            query = query.replace(matchedString, "." + attributeToSubstitute);
        }

        logger.debug("OS_SUBTYPE: Query - After Substitution {}", query);
        return query;
    }

    /**
     * It searches for subType field and its in queryStringQuery and returns appropriate value based on conditions
     *
     * @param queryObject queryObject
     * @return subType value
     * @throws BadRequestException if invalid combinations of subType passed
     */
    public static String getSubTypeNameFromQueryStringQuery(QueryObject queryObject) throws BadRequestException {
        String queryStringQuery;
        if (queryObject.getQuery() != null) {
            queryStringQuery = queryObject.getQuery().getQueryStringQuery();
        } else {
            queryStringQuery = queryObject.getQueryStringQuery();
        }
        if (!StringUtils.isEmpty(queryStringQuery)) {
            String findSubtypeRegex = "(subType){1}[\\s]*(:){1}[\\s]*[-\\d\\w()\\\"]+[\\s]*";
            Pattern pattern = Pattern.compile(findSubtypeRegex);
            Matcher matcher = pattern.matcher(queryStringQuery);
            String finalSubtypeValue = null;
            while (matcher.find()) {
                String matchedValue = matcher.group();
                if (StringUtils.isNotEmpty(matchedValue) && !matchedValue.contains(":")) {
                    return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
                }
                String subTypeValue = matcher.group().split(":")[1];

                //A. Handle Explicit Error Conditions.
                if (subTypeValue == null) {
                    //Something went wrong, value of subType shouldn't be null here.
                    throw new BadRequestException("Please provide a valid value for subType against which the "
                            + "search should be performed");
                } else if (subTypeValue.trim().startsWith("(")) {
                    //this operation is currently not supported.
                    throw new BadRequestException("This format of querying is not currently supported for subType. "
                            + "The correct usage would be - subType: ext_testSubtype");
                }

                /***
                 * B. MULTIPLE SUBTYPE SUPPORT:
                 * If in this iteration finalSubtypeValue is not null, that means
                 * it was assigned a value in last iteration.
                 * And matchedValue has matched for second time - indicating multiple
                 * subtype clauses.
                 */
                if (finalSubtypeValue != null) {
                    return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
                }
                finalSubtypeValue = subTypeValue.trim();
            }

            if (finalSubtypeValue != null) {
                /***
                 *  C. SINGLE SUBTYPE SUPPORT:
                 *  Handle Single Valid Subtype Scenario (this includes explicit null query -
                 *     which invokes mustnot)
                 *     finalSubtypeValue can contain "", null, "null", "ext_validSubtype".
                 *     null means the Java null - similar meaning as non-existent.
                 *     "null" means if app team has a valid subtype named null.
                 *     "ext_someSubtype" is a valid string subtype the app team has configured.
                 */
                if (finalSubtypeValue.equals("\"\"")) {
                    return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
                } else if (finalSubtypeValue.equalsIgnoreCase("null")) {
                    return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
                }

                return finalSubtypeValue.replace("\"", "");
            } else {
                /***
                 * D. NON-EXISTENT SUBTYPE SUPPORT:
                 * We return regex * for non existent subtype, since user might need both
                 * base and subtyped documents.
                 */
                return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
            }
        }
        return BaseWorldviewClient.QUERY_ALL_SUBTYPE;
    }
}
