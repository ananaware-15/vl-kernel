package com.tracelink.dnp.sdk.authzclient.utils;

import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Collections;

public class AuthQueryUtils {
    private static long maxResults = 1000;

    /**
     *
     * @param schemaId schema id for query
     * @param constants constants to be searched
     * @return query json
     */
    public static JsonObject getQuery(String schemaId, String constants) {
        JsonObject jsonQuery  = new JsonObject();
        JsonObject predicate = getPredicate(schemaId,constants);
        return jsonQuery.put("predicates",new JsonArray(Collections.singletonList(predicate)))
                .put("maximumResults",maxResults)
                .put("pagingInfo", "")
                .put("keyFormat","OBJECT_ID");
    }

    private static JsonObject getPredicate(String schemaId,String constant) {
        JsonObject jsonPredicate  = new JsonObject();
        JsonObject clause = getClause(schemaId,constant);
        jsonPredicate.put("type","PREDICATE")
                .put("logicalOperator","TRUE")
                .put("clauses",new JsonArray(Collections.singletonList(clause)));
        return jsonPredicate;
    }

    private static JsonObject getClause(String schemaId,String constants) {
        JsonObject jsonClause  = new JsonObject();
        jsonClause.put("type","TERM")
                .put("comparisonOperator","EQ")
                .put("schemaId",schemaId)
                .put("attributeName","indexFromId")
                .put("constants",new JsonArray(Collections.singletonList(constants)));
        return jsonClause;
    }
}