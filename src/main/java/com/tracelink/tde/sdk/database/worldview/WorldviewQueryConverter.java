package com.tracelink.tde.sdk.database.worldview;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.database.query.Predicate;
import com.tracelink.tde.api.database.query.Query;
import com.tracelink.tde.api.database.query.QueryWithScope;
import com.tracelink.tde.api.database.query.Term;
import com.tracelink.wv.client.query.QueryBuilder;
import com.tracelink.wv.common.model.query.predicates.And;
import com.tracelink.wv.common.model.query.predicates.Or;
import com.tracelink.wv.common.model.query.predicates.True;
import com.tracelink.wv.common.model.query.terms.AtLeast;
import com.tracelink.wv.common.model.query.terms.AtMost;
import com.tracelink.wv.common.model.query.terms.Closed;
import com.tracelink.wv.common.model.query.terms.ClosedOpen;
import com.tracelink.wv.common.model.query.terms.Equals;
import com.tracelink.wv.common.model.query.terms.GreaterThan;
import com.tracelink.wv.common.model.query.terms.In;
import com.tracelink.wv.common.model.query.terms.LessThan;
import com.tracelink.wv.common.model.query.terms.NotEquals;
import com.tracelink.wv.common.model.query.terms.Open;
import com.tracelink.wv.common.model.query.terms.OpenClosed;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

public class WorldviewQueryConverter implements QueryBuilder {

    private final static WorldviewQueryConverter converter = new WorldviewQueryConverter();

    public static Try<com.tracelink.wv.common.model.query.QueryWithScope> toWorldviewQueryWithScope(Query query) {
        return Try.ofNullable(query)
                .flatMap(converter::toWorldviewQuery)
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

    private Try<com.tracelink.wv.common.model.query.Query> toWorldviewQuery(Query query) {
        return Try.ofNullable(query)
                .map(Query::getPredicates)
                .flatMap(this::toWorldviewPredicates)
                .map(
                        predicates -> com.tracelink.wv.common.model.query.Query.builder()
                                    .setPredicates(predicates)
                                    .setKeyFormat(toWorldviewKeyFormat(query.getKeyFormat()))
                                    .setMaximumResults(query.getMaximumResults())
                                    .setPagingInfo(query.getPagingInfo())
                                    .build()
                );
    }

    private com.tracelink.wv.common.model.query.Query.KeyFormat toWorldviewKeyFormat(Query.KeyFormat keyFormat) {
        com.tracelink.wv.common.model.query.Query.KeyFormat wvKeyFormat = null;
        switch (keyFormat) {
            case OBJECT_ID:
                wvKeyFormat = com.tracelink.wv.common.model.query.Query.KeyFormat.OBJECT_ID;
                break;
            case PRIMARY_KEY:
                wvKeyFormat = com.tracelink.wv.common.model.query.Query.KeyFormat.PRIMARY_KEY;
                break;
        }
        return wvKeyFormat;
    }

    private Try<List<com.tracelink.wv.common.model.query.predicates.Predicate>> toWorldviewPredicates(List<Predicate> predicates) {
        return Try.ofNullable(predicates)
                .map(
                        predicateList -> predicates.stream()
                                    .map(this::toWorldviewPredicate)
                                    .map(Try::get)
                                    .collect(Collectors.toList())
                );
    }

    private Try<com.tracelink.wv.common.model.query.predicates.Predicate> toWorldviewPredicate(Predicate predicate) {
        return Try.ofNullable(predicate)
                .map(
                        p -> p.getClauses().stream()
                                .map(
                                        clause -> {
                                            com.tracelink.wv.common.model.query.Clause c;
                                            if (clause instanceof Predicate) {
                                                c = toWorldviewPredicate((Predicate) clause).get();
                                            } else {
                                                c = converter.toWorldviewTerm((Term) clause).get();
                                            }
                                            return c;
                                        })
                                .collect(Collectors.toList()))
                .map(
                        clauses -> {
                            com.tracelink.wv.common.model.query.predicates.Predicate p;
                            switch (predicate.getLogicalOperator()) {
                                case TRUE:
                                    p = new True(clauses.get(0));
                                    break;
                                case AND:
                                    p = new And(clauses);
                                    break;
                                case OR:
                                    p = new Or(clauses);
                                    break;
                                default:
                                    throw new UnsupportedOperationException("unsupported logical operator: "
                                            + predicate.getLogicalOperator().name());
                            }
                            return p;
                        }
                );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toWorldviewTerm(Term term) {
        Try<com.tracelink.wv.common.model.query.terms.Term> t;
        switch (term.getComparisonOperator()) {
            case EQ:
                t = toEquals(term);
                break;
            case NE:
                t = toNotEquals(term);
                break;
            case GT:
                t = toGreaterThan(term);
                break;
            case GE:
                t = toAtLeast(term);
                break;
            case LT:
                t = toLessThan(term);
                break;
            case LE:
                t = toAtMost(term);
                break;
            case CLOSED:
                t = toClosed(term);
                break;
            case OPEN:
                t = toOpen(term);
                break;
            case CLOSED_OPEN:
                t = toClosedOpen(term);
                break;
            case OPEN_CLOSED:
                t = toOpenClosed(term);
                break;
            case IN:
                t = toIn(term);
                break;
            case WILDCARD:
                t = Try.ofNullable(wildcard(term.getSchemaId(), term.getAttributeName(), (String) term.getConstants()[0]));
                break;
            case DB_FTS:
                t = Try.ofNullable(wvfts(term.getSchemaId(), term.getAttributeName(), (String) term.getConstants()[0]));
                break;
            case LUCENE_FTS:
                Term.FtsInfo ftsInfo = term.getFtsInfo();
                t = Try.ofNullable(fts(ftsInfo.getValue(),
                        ftsInfo.getSortFieldMap(), ftsInfo.getPageIndex(), ftsInfo.getPageSize()));
                break;
            default:
                t = Try.failure(new UnsupportedOperationException("unsupported comparison operation: "
                        + term.getComparisonOperator()));
        }
        return t;
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toEquals(Term term) {
        return Try.of(
                () -> {
                    Equals t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = equal(schemaId, attributeName, (String) v);
                    } else if (v instanceof Integer) {
                        t = equal(schemaId, attributeName, (Integer) v);
                    } else if (v instanceof Long) {
                        t = equal(schemaId, attributeName, (Long) v);
                    } else if (v instanceof Float) {
                        t = equal(schemaId, attributeName, (Float) v);
                    } else if (v instanceof Double) {
                        t = equal(schemaId, attributeName, (Double) v);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toNotEquals(Term term) {
        return Try.of(
                () -> {
                    NotEquals t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = notEqual(schemaId, attributeName, (String) v);
                    } else if (v instanceof Integer) {
                        t = notEqual(schemaId, attributeName, (Integer) v);
                    } else if (v instanceof Long) {
                        t = notEqual(schemaId, attributeName, (Long) v);
                    } else if (v instanceof Float) {
                        t = notEqual(schemaId, attributeName, (Float) v);
                    } else if (v instanceof Double) {
                        t = notEqual(schemaId, attributeName, (Double) v);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toGreaterThan(Term term) {
        return Try.of(
                () -> {
                    GreaterThan t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = greaterThan(schemaId, attributeName, (String) v);
                    } else if (v instanceof Integer) {
                        t = greaterThan(schemaId, attributeName, (Integer) v);
                    } else if (v instanceof Long) {
                        t = greaterThan(schemaId, attributeName, (Long) v);
                    } else if (v instanceof Float) {
                        t = greaterThan(schemaId, attributeName, (Float) v);
                    } else if (v instanceof Double) {
                        t = greaterThan(schemaId, attributeName, (Double) v);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toLessThan(Term term) {
        return Try.of(
                () -> {
                    LessThan t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = lessThan(schemaId, attributeName, (String) v);
                    } else if (v instanceof Integer) {
                        t = lessThan(schemaId, attributeName, (Integer) v);
                    } else if (v instanceof Long) {
                        t = lessThan(schemaId, attributeName, (Long) v);
                    } else if (v instanceof Float) {
                        t = lessThan(schemaId, attributeName, (Float) v);
                    } else if (v instanceof Double) {
                        t = lessThan(schemaId, attributeName, (Double) v);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toAtMost(Term term) {
        return Try.of(
                () -> {
                    AtMost t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = atMost(schemaId, attributeName, (String) v);
                    } else if (v instanceof Integer) {
                        t = atMost(schemaId, attributeName, (Integer) v);
                    } else if (v instanceof Long) {
                        t = atMost(schemaId, attributeName, (Long) v);
                    } else if (v instanceof Float) {
                        t = atMost(schemaId, attributeName, (Float) v);
                    } else if (v instanceof Double) {
                        t = atMost(schemaId, attributeName, (Double) v);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toAtLeast(Term term) {
        return Try.of(
                () -> {
                    AtLeast t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = atLeast(schemaId, attributeName, (String) v);
                    } else if (v instanceof Integer) {
                        t = atLeast(schemaId, attributeName, (Integer) v);
                    } else if (v instanceof Long) {
                        t = atLeast(schemaId, attributeName, (Long) v);
                    } else if (v instanceof Float) {
                        t = atLeast(schemaId, attributeName, (Float) v);
                    } else if (v instanceof Double) {
                        t = atLeast(schemaId, attributeName, (Double) v);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );

    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toClosed(Term term) {
        return Try.of(
                () -> {
                    Closed t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v1 = term.getConstants()[0];
                    Object v2 = term.getConstants()[1];
                    if (v1 instanceof String) {
                        t = closed(schemaId, attributeName, (String) v1, (String) v2);
                    } else if (v1 instanceof Integer) {
                        t = closed(schemaId, attributeName, (Integer) v1, (Integer) v2);
                    } else if (v1 instanceof Long) {
                        t = closed(schemaId, attributeName, (Long) v1, (Long) v2);
                    } else if (v1 instanceof Float) {
                        t = closed(schemaId, attributeName, (Float) v1, (Float) v2);
                    } else if (v1 instanceof Double) {
                        t = closed(schemaId, attributeName, (Double) v1, (Double) v2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v1.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toOpen(Term term) {
        return Try.of(
                () -> {
                    Open t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v1 = term.getConstants()[0];
                    Object v2 = term.getConstants()[1];
                    if (v1 instanceof String) {
                        t = open(schemaId, attributeName, (String) v1, (String) v2);
                    } else if (v1 instanceof Integer) {
                        t = open(schemaId, attributeName, (Integer) v1, (Integer) v2);
                    } else if (v1 instanceof Long) {
                        t = open(schemaId, attributeName, (Long) v1, (Long) v2);
                    } else if (v1 instanceof Float) {
                        t = open(schemaId, attributeName, (Float) v1, (Float) v2);
                    } else if (v1 instanceof Double) {
                        t = open(schemaId, attributeName, (Double) v1, (Double) v2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v1.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toClosedOpen(Term term) {
        return Try.of(
                () -> {
                    ClosedOpen t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v1 = term.getConstants()[0];
                    Object v2 = term.getConstants()[1];
                    if (v1 instanceof String) {
                        t = closedOpen(schemaId, attributeName, (String) v1, (String) v2);
                    } else if (v1 instanceof Integer) {
                        t = closedOpen(schemaId, attributeName, (Integer) v1, (Integer) v2);
                    } else if (v1 instanceof Long) {
                        t = closedOpen(schemaId, attributeName, (Long) v1, (Long) v2);
                    } else if (v1 instanceof Float) {
                        t = closedOpen(schemaId, attributeName, (Float) v1, (Float) v2);
                    } else if (v1 instanceof Double) {
                        t = closedOpen(schemaId, attributeName, (Double) v1, (Double) v2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v1.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toOpenClosed(Term term) {
        return Try.of(
                () -> {
                    OpenClosed t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v1 = term.getConstants()[0];
                    Object v2 = term.getConstants()[1];
                    if (v1 instanceof String) {
                        t = openClosed(schemaId, attributeName, (String) v1, (String) v2);
                    } else if (v1 instanceof Integer) {
                        t = openClosed(schemaId, attributeName, (Integer) v1, (Integer) v2);
                    } else if (v1 instanceof Long) {
                        t = openClosed(schemaId, attributeName, (Long) v1, (Long) v2);
                    } else if (v1 instanceof Float) {
                        t = openClosed(schemaId, attributeName, (Float) v1, (Float) v2);
                    } else if (v1 instanceof Double) {
                        t = openClosed(schemaId, attributeName, (Double) v1, (Double) v2);
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v1.getClass().getName());
                    }
                    return t;
                }
        );
    }

    private Try<com.tracelink.wv.common.model.query.terms.Term> toIn(Term term) {
        return Try.of(
                () -> {
                    In t;
                    String schemaId = term.getSchemaId();
                    String attributeName = term.getAttributeName();
                    Object v = term.getConstants()[0];
                    if (v instanceof String) {
                        t = in(schemaId, attributeName, (String[]) term.getConstants());
                    } else if (v instanceof Integer) {
                        t = in(schemaId, attributeName, (Integer[]) term.getConstants());
                    } else if (v instanceof Long) {
                        t = in(schemaId, attributeName, (Long[]) term.getConstants());
                    } else if (v instanceof Float) {
                        t = in(schemaId, attributeName, (Float[]) term.getConstants());
                    } else if (v instanceof Double) {
                        t = in(schemaId, attributeName, (Double[]) term.getConstants());
                    } else {
                        throw new UnsupportedOperationException("unsupported type: " + v.getClass().getName());
                    }
                    return t;
                }
        );
    }
}
