package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.QueryWithScope;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.exceptions.ValidationException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.common.model.query.QueryBuilder;
import com.tracelink.wv.common.model.query.predicates.And;
import com.tracelink.wv.common.model.query.predicates.Or;
import com.tracelink.wv.common.model.query.predicates.True;
import com.tracelink.wv.common.model.query.terms.Equals;
import com.tracelink.wv.common.model.query.terms.GreaterThan;
import com.tracelink.wv.common.model.query.terms.LessThan;
import com.tracelink.wv.common.model.query.terms.NotEquals;
import com.tracelink.wv.common.model.query.terms.In;
import com.tracelink.wv.common.model.query.terms.AtLeast;
import com.tracelink.wv.common.model.query.terms.AtMost;
import com.tracelink.wv.common.model.query.terms.Closed;
import com.tracelink.wv.common.model.query.terms.ClosedOpen;
import com.tracelink.wv.common.model.query.terms.Open;
import com.tracelink.wv.common.model.query.terms.OpenClosed;
import com.tracelink.wv.common.model.query.terms.OrderByBuilder;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.wv.common.util.WorldviewDatabaseUtils.toEffectiveSchemaId;

public class TLDBQueryConverter implements QueryBuilder {

    private static final TLDBQueryConverter CONVERTER = new TLDBQueryConverter();

    /**
     * Convert query in dnp-api to Worldview QueryWithScope
     *
     * @param query               query from user
     * @param emptyAllowedIndexes indexes which allow empty/null values
     * @return Worldview QueryWithScope
     */
    public static Try<com.tracelink.wv.common.model.query.QueryWithScope> toWorldviewQueryWithScope(
            Query query, List<String> emptyAllowedIndexes) {
        return Try.ofNullable(query)
                .flatMap(queryToConvert -> CONVERTER.toWorldviewQuery(queryToConvert, emptyAllowedIndexes))
                .map(com.tracelink.wv.common.model.query.QueryWithScope::new)
                .map(qws -> {
                    List<String> scopes = new ArrayList<>();
                    if (query instanceof QueryWithScope) {
                        scopes.addAll(((QueryWithScope) query).getIndexScopes());
                    }
                    qws.setIndexScopes(scopes);
                    return qws;
                });
    }

    private Try<com.tracelink.wv.common.model.query.Query> toWorldviewQuery(Query query,
                                                                            List<String> emptyAllowedIndexes) {
        return Try.ofNullable(query)
                .map(q -> {
                    if (q.getMaximumResults() <= 0) {
                        q.setMaximumResults(Query.DEFAULT_MAXIMUM_RESULTS);
                    }
                    return q;
                })
                .map(Query::getPredicates)
                .flatMap(predicatesToConvert -> toWorldviewPredicates(predicatesToConvert, emptyAllowedIndexes))
                .flatMap(
                        predicates -> com.tracelink.wv.common.model.query.Query.builder()
                                .setPredicates(predicates)
                                .setKeyFormat(toWorldviewKeyFormat(query.getKeyFormat()).get())
                                .setMaximumResults(query.getMaximumResults())
                                .setPagingInfo(query.getPagingInfo())
                                .build()
                );
    }

    private Try<com.tracelink.wv.common.model.query.Query.KeyFormat> toWorldviewKeyFormat(Query.KeyFormat keyFormat) {
        return Try.ofNullable(keyFormat)
                .map(
                        kf -> {
                            com.tracelink.wv.common.model.query.Query.KeyFormat wvKeyFormat;
                            switch (kf) {
                                case OBJECT_ID:
                                    wvKeyFormat = com.tracelink.wv.common.model.query.Query.KeyFormat.OBJECT_ID;
                                    break;
                                case PRIMARY_KEY:
                                    wvKeyFormat = com.tracelink.wv.common.model.query.Query.KeyFormat.PRIMARY_KEY;
                                    break;
                                default:
                                    throw new UnsupportedOperationException("unsupported key format: "
                                            + kf.name());
                            }
                            return wvKeyFormat;
                        }
                );
    }

    private Try<List<com.tracelink.wv.common.model.query.predicates.Predicate>> toWorldviewPredicates(
            List<Predicate> predicates, List<String> emptyAllowedIndexes) {
        return Try.ofNullable(predicates)
                .map(
                        predicateList -> predicates.stream()
                                .map(predicate -> toWorldviewPredicate(predicate, emptyAllowedIndexes))
                                .map(Try::get)
                                .collect(Collectors.toList())
                );
    }

    private Try<com.tracelink.wv.common.model.query.predicates.Predicate> toWorldviewPredicate(
            Predicate predicate, List<String> emptyAllowedIndexes) {
        return Try.ofNullable(predicate)
                .map(
                        p -> p.getClauses().stream()
                                .map(
                                        clause -> {
                                            com.tracelink.wv.common.model.query.Clause wvClause;
                                            if (clause instanceof Predicate) {
                                                wvClause = toWorldviewPredicate((Predicate) clause, emptyAllowedIndexes)
                                                        .get();
                                            } else {
                                                //remove from here
//                                                var term = (Term) clause;
//                                                var attributeName = term.getAttributeName();
//                                                var constants = term.getConstants();
//                                                if (emptyAllowedIndexes.contains(attributeName)) {
//                                                    if (constants.length == 0) {
//                                                        constants = new Object[]{"TL_NULL_VALUE"};
//                                                    } else {
//                                                        for (int i = 0; i < constants.length; i++) {
//                                                            if (((String)constants[i]).length() == 0) {
//                                                                constants[i] = "TL_EMPTY_VALUE";
//                                                            }
//                                                        }
//                                                    }
//                                                }
//                                                var modifiedTerm = Term.builder()
//                                                        .setSchemaId(term.getSchemaId())
//                                                        .setComparisonOperator(term.getComparisonOperator())
//                                                        .setFtsInfo(term.getFtsInfo())
//                                                        .setAttributeName(attributeName)
//                                                        .setConstants(constants)
//                                                        .build();
                                                //till here and move to docker-wv-server
                                                wvClause = CONVERTER.toWorldviewTerm((Term)clause,
                                                        emptyAllowedIndexes).get();
                                            }
                                            return wvClause;
                                        })
                                .collect(Collectors.toList()))
                .map(
                        clauses -> {
                            com.tracelink.wv.common.model.query.predicates.Predicate wvPredicate;
                            switch (predicate.getLogicalOperator()) {
                                case TRUE:
                                    wvPredicate = new True(clauses.get(0));
                                    break;
                                case AND:
                                    wvPredicate = new And(clauses);
                                    break;
                                case OR:
                                    wvPredicate = new Or(clauses);
                                    break;
                                default:
                                    throw new UnsupportedOperationException("unsupported logical operator: "
                                            + predicate.getLogicalOperator().name());
                            }
                            return wvPredicate;
                        }
                );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toWorldviewTerm(Term term,
                                                                                List<String> emptyAllowedIndexes) {
        Try<com.tracelink.wv.common.model.query.terms.Term> wvTerm;
        switch (term.getComparisonOperator()) {
            case EQ:
                wvTerm = toEquals(term, emptyAllowedIndexes);
                break;
            case NE:
                wvTerm = toNotEquals(term, emptyAllowedIndexes);
                break;
            case GT:
                wvTerm = toGreaterThan(term);
                break;
            case GE:
                wvTerm = toAtLeast(term);
                break;
            case LT:
                wvTerm = toLessThan(term);
                break;
            case LE:
                wvTerm = toAtMost(term);
                break;
            case CLOSED:
                wvTerm = toClosed(term);
                break;
            case OPEN:
                wvTerm = toOpen(term);
                break;
            case CLOSED_OPEN:
                wvTerm = toClosedOpen(term);
                break;
            case OPEN_CLOSED:
                wvTerm = toOpenClosed(term);
                break;
            case IN:
                wvTerm = toIn(term, emptyAllowedIndexes);
                break;
            case WILDCARD:
                if (StringUtils.isEmpty(term.getAttributeName())) {
                    wvTerm = Try.failure(new ValidationException(
                            "toWorldviewTerm: Empty attributeName in query, comparisonOperator: WILDCARD"));
                } else {
                    wvTerm = Try.ofNullable(wildcard(toEffectiveSchemaId(term.getSchemaId()),
                            term.getAttributeName(), (String) term.getConstants()[0]));
                }
                break;
            case DB_FTS:
                if (StringUtils.isEmpty(term.getAttributeName())) {
                    wvTerm = Try.failure(new ValidationException(
                            "toWorldviewTerm: Empty attributeName in query, comparisonOperator: DB_FTS"));
                } else {
                    wvTerm = Try.ofNullable(wvfts(toEffectiveSchemaId(term.getSchemaId()),
                            term.getAttributeName(), (String) term.getConstants()[0]));
                }
                break;
            case LUCENE_FTS:
            case LUCENE_FACETED:
                Term.FtsInfo ftsInfo = term.getFtsInfo();
                // For sort map in FtsInfo, true for ascending, false for descending.
                // TLDB is taking isReversedSortMap, which is opposite to the sort map in FtsInfo. We need to convert it
                // before sending to TLDB.
                OrderByBuilder isReversedSortMapBuilder = OrderByBuilder.newBuilder();
                if (ftsInfo.getSortFieldMap() != null) {
                    for (String indexName : ftsInfo.getSortFieldMap().keySet()) {
                        isReversedSortMapBuilder.setOrderByField(indexName, !ftsInfo.getSortFieldMap().get(indexName));
                    }
                }
                wvTerm = Try.ofNullable(fts(toEffectiveSchemaId(term.getSchemaId()), ftsInfo.getValue(),
                        isReversedSortMapBuilder.build(), ftsInfo.getPageIndex()));
                break;
            default:
                wvTerm = Try.failure(new UnsupportedOperationException("unsupported comparison operation: "
                        + term.getComparisonOperator()));
        }
        return wvTerm.peek(t -> t.setOrigSchemaId(term.getSchemaId()));
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toEquals(Term term, List<String> emptyAllowedIndexes) {
        return Try.of(
                () -> {
                    Equals wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: EQ");
                    }
                    if (ArrayUtils.isEmpty(term.getConstants()) || term.getConstants()[0] == null) {
                        if (!emptyAllowedIndexes.contains(attributeName)) {
                            throw new UnsupportedOperationException("unsupported type: term constant missing or null");
                        } else {
                            wvTerm = equal(schemaId, attributeName, (String) null);
                            return wvTerm;
                        }
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = equal(schemaId, attributeName, (String) constant);
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = equal(schemaId, attributeName, Long.valueOf((Integer) constant));
                    } else if (constant instanceof Long) {
                        wvTerm = equal(schemaId, attributeName, (Long) constant);
                    } else if (constant instanceof Float) {
                        wvTerm = equal(schemaId, attributeName, (Float) constant);
                    } else if (constant instanceof Double) {
                        wvTerm = equal(schemaId, attributeName, (Double) constant);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toNotEquals(Term term,
                                                                            List<String> emptyAllowedIndexes) {
        return Try.of(
                () -> {
                    NotEquals wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: NE");
                    }
                    if (ArrayUtils.isEmpty(term.getConstants()) || term.getConstants()[0] == null) {
                        if (!emptyAllowedIndexes.contains(attributeName)) {
                            throw new UnsupportedOperationException("unsupported type: term constant missing or null");
                        } else {
                            wvTerm = notEqual(schemaId, attributeName, (String) null);
                            return wvTerm;
                        }
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = notEqual(schemaId, attributeName, (String) constant);
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = notEqual(schemaId, attributeName, Long.valueOf((Integer) constant));
                    } else if (constant instanceof Long) {
                        wvTerm = notEqual(schemaId, attributeName, (Long) constant);
                    } else if (constant instanceof Float) {
                        wvTerm = notEqual(schemaId, attributeName, (Float) constant);
                    } else if (constant instanceof Double) {
                        wvTerm = notEqual(schemaId, attributeName, (Double) constant);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toGreaterThan(Term term) {
        return Try.of(
                () -> {
                    GreaterThan wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: GT");
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = greaterThan(schemaId, attributeName, (String) constant);
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = greaterThan(schemaId, attributeName, Long.valueOf((Integer) constant));
                    } else if (constant instanceof Long) {
                        wvTerm = greaterThan(schemaId, attributeName, (Long) constant);
                    } else if (constant instanceof Float) {
                        wvTerm = greaterThan(schemaId, attributeName, (Float) constant);
                    } else if (constant instanceof Double) {
                        wvTerm = greaterThan(schemaId, attributeName, (Double) constant);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toLessThan(Term term) {
        return Try.of(
                () -> {
                    LessThan wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: LT");
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = lessThan(schemaId, attributeName, (String) constant);
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = lessThan(schemaId, attributeName, Long.valueOf((Integer) constant));
                    } else if (constant instanceof Long) {
                        wvTerm = lessThan(schemaId, attributeName, (Long) constant);
                    } else if (constant instanceof Float) {
                        wvTerm = lessThan(schemaId, attributeName, (Float) constant);
                    } else if (constant instanceof Double) {
                        wvTerm = lessThan(schemaId, attributeName, (Double) constant);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toAtMost(Term term) {
        return Try.of(
                () -> {
                    AtMost wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: LE");
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = atMost(schemaId, attributeName, (String) constant);
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = atMost(schemaId, attributeName, Long.valueOf((Integer) constant));
                    } else if (constant instanceof Long) {
                        wvTerm = atMost(schemaId, attributeName, (Long) constant);
                    } else if (constant instanceof Float) {
                        wvTerm = atMost(schemaId, attributeName, (Float) constant);
                    } else if (constant instanceof Double) {
                        wvTerm = atMost(schemaId, attributeName, (Double) constant);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toAtLeast(Term term) {
        return Try.of(
                () -> {
                    AtLeast wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: GE");
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = atLeast(schemaId, attributeName, (String) constant);
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = atLeast(schemaId, attributeName, Long.valueOf((Integer) constant));
                    } else if (constant instanceof Long) {
                        wvTerm = atLeast(schemaId, attributeName, (Long) constant);
                    } else if (constant instanceof Float) {
                        wvTerm = atLeast(schemaId, attributeName, (Float) constant);
                    } else if (constant instanceof Double) {
                        wvTerm = atLeast(schemaId, attributeName, (Double) constant);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );

    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toClosed(Term term) {
        return Try.of(
                () -> {
                    Closed wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: CLOSED");
                    }
                    Object constant1 = term.getConstants()[0];
                    Object constant2 = term.getConstants()[1];
                    if (constant1 instanceof String) {
                        wvTerm = closed(schemaId, attributeName, (String) constant1, (String) constant2);
                    } else if (constant1 instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = closed(schemaId, attributeName,
                                Long.valueOf((Integer) constant1), Long.valueOf((Integer) constant2));
                    } else if (constant1 instanceof Long) {
                        wvTerm = closed(schemaId, attributeName, (Long) constant1, (Long) constant2);
                    } else if (constant1 instanceof Float) {
                        wvTerm = closed(schemaId, attributeName, (Float) constant1, (Float) constant2);
                    } else if (constant1 instanceof Double) {
                        wvTerm = closed(schemaId, attributeName, (Double) constant1, (Double) constant2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant1.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toOpen(Term term) {
        return Try.of(
                () -> {
                    Open wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: OPEN");
                    }
                    Object constant1 = term.getConstants()[0];
                    Object constant2 = term.getConstants()[1];
                    if (constant1 instanceof String) {
                        wvTerm = open(schemaId, attributeName, (String) constant1, (String) constant2);
                    } else if (constant1 instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = open(schemaId, attributeName,
                                Long.valueOf((Integer) constant1), Long.valueOf((Integer) constant2));
                    } else if (constant1 instanceof Long) {
                        wvTerm = open(schemaId, attributeName, (Long) constant1, (Long) constant2);
                    } else if (constant1 instanceof Float) {
                        wvTerm = open(schemaId, attributeName, (Float) constant1, (Float) constant2);
                    } else if (constant1 instanceof Double) {
                        wvTerm = open(schemaId, attributeName, (Double) constant1, (Double) constant2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant1.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toClosedOpen(Term term) {
        return Try.of(
                () -> {
                    ClosedOpen wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: CLOSED_OPEN");
                    }
                    Object constant1 = term.getConstants()[0];
                    Object constant2 = term.getConstants()[1];
                    if (constant1 instanceof String) {
                        wvTerm = closedOpen(schemaId, attributeName, (String) constant1, (String) constant2);
                    } else if (constant1 instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = closedOpen(schemaId, attributeName,
                                Long.valueOf((Integer) constant1), Long.valueOf((Integer) constant2));
                    } else if (constant1 instanceof Long) {
                        wvTerm = closedOpen(schemaId, attributeName, (Long) constant1, (Long) constant2);
                    } else if (constant1 instanceof Float) {
                        wvTerm = closedOpen(schemaId, attributeName, (Float) constant1, (Float) constant2);
                    } else if (constant1 instanceof Double) {
                        wvTerm = closedOpen(schemaId, attributeName, (Double) constant1, (Double) constant2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant1.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toOpenClosed(Term term) {
        return Try.of(
                () -> {
                    OpenClosed wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: OPEN_CLOSED");
                    }
                    Object constant1 = term.getConstants()[0];
                    Object constant2 = term.getConstants()[1];
                    if (constant1 instanceof String) {
                        wvTerm = openClosed(schemaId, attributeName, (String) constant1, (String) constant2);
                    } else if (constant1 instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        wvTerm = openClosed(schemaId, attributeName,
                                Long.valueOf((Integer) constant1), Long.valueOf((Integer) constant2));
                    } else if (constant1 instanceof Long) {
                        wvTerm = openClosed(schemaId, attributeName, (Long) constant1, (Long) constant2);
                    } else if (constant1 instanceof Float) {
                        wvTerm = openClosed(schemaId, attributeName, (Float) constant1, (Float) constant2);
                    } else if (constant1 instanceof Double) {
                        wvTerm = openClosed(schemaId, attributeName, (Double) constant1, (Double) constant2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant1.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toIn(Term term, List<String> emptyAllowedIndexes) {
        return Try.of(
                () -> {
                    In wvTerm;
                    String schemaId = toEffectiveSchemaId(term.getSchemaId());
                    String attributeName = term.getAttributeName();
                    if (StringUtils.isEmpty(attributeName)) {
                        throw new ValidationException(
                                "toWorldviewTerm: Empty attributeName in query, comparisonOperator: IN");
                    }
                    Object constant = term.getConstants()[0];
                    if (constant instanceof String) {
                        wvTerm = in(schemaId, attributeName,
                                Arrays.copyOf(term.getConstants(), term.getConstants().length, String[].class));
                    } else if (constant instanceof Integer) {
                        // Treat Int same as Long, convert constant to Long.
                        Integer[] ints =
                                Arrays.copyOf(term.getConstants(), term.getConstants().length, Integer[].class);
                        Long[] longs = new Long[ints.length];
                        for (int i = 0; i < longs.length; i++) {
                            longs[i] = Long.valueOf(ints[i]);
                        }
                        wvTerm = in(schemaId, attributeName, longs);
                    } else if (constant instanceof Long) {
                        wvTerm = in(schemaId, attributeName,
                                Arrays.copyOf(term.getConstants(), term.getConstants().length, Long[].class));
                    } else if (constant instanceof Float) {
                        wvTerm = in(schemaId, attributeName,
                                Arrays.copyOf(term.getConstants(), term.getConstants().length, Float[].class));
                    } else if (constant instanceof Double) {
                        wvTerm = in(schemaId, attributeName,
                                Arrays.copyOf(term.getConstants(), term.getConstants().length, Double[].class));
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + constant.getClass().getName());
                    }
                    return wvTerm;
                }
        );
    }
}
