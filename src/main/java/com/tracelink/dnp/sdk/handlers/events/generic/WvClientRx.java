package com.tracelink.dnp.sdk.handlers.events.generic;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.LogicalOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Predicate;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Collectors;

class WvClientRx {

    private static final String SCHEMA_CONNECTOR = "#";
    private static final String CREATE_OPERATION = "create";
    private static final String UPDATE_OPERATION = "update";
    private static final String READ_OPERATION = "read";
    private static final String DELETE_OPERATION = "delete";
    private static final String GET_MANY_OPERATION = "getMany";

    private final DnpContextRx context;

    WvClientRx(DnpContextRx context) {
        this.context = context;
    }

    /**
     * Database create operation.
     *
     * @param jsonObject - Object to write, in JSON format
     * @return Object ID
     */
    public Single<String> create(String jsonObject) {
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.insertOne(jsonObject, WriteContext.builder().build()))
                .map(result -> result.documents().get(0))
                .map(entry -> entry.primaryKey().split(SCHEMA_CONNECTOR)[1])
                .onErrorResumeNext(ex -> Single.error(handleError(ex, jsonObject, CREATE_OPERATION)));
    }

    /**
     * Database update operation.
     *
     * @param jsonObject - Object to write, in JSON format
     * @return Object ID
     */
    public Single<String> update(String jsonObject) {
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.saveOne(jsonObject, WriteContext.builder().build()))
                .map(result -> result.documents().get(0))
                .map(entry -> entry.primaryKey().split(SCHEMA_CONNECTOR)[1])
                .onErrorResumeNext(ex -> Single.error(handleError(ex, jsonObject, UPDATE_OPERATION)));
    }

    /**
     * Database read operation.
     *
     * @param id       - Object ID
     * @param schemaId - Schema ID
     * @return Object read, in JSON format
     */
    public Single<String> read(String id, String schemaId) {
        String primaryKey = schemaId + SCHEMA_CONNECTOR + id;
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.getOne(primaryKey, ReadContext.builder().build()))
                .map(readResult -> readResult.documents().stream().findFirst())
                .map(Optional::get)
                .map(ReadResultEntry::payload)
                .map(Optional::get)
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id, READ_OPERATION)));
    }

    /**
     * Database Delete operation.
     *
     * @param id       - Object ID
     * @param schemaId - Schema ID
     * @return Completable (success/fail)
     */
    public Completable delete(String id, String schemaId) {
        String primaryKey = schemaId + SCHEMA_CONNECTOR + id;
        TLDBClientRx client = context.worldview().tldb();
        return Single.just(client)
                .flatMap(cli -> cli.deleteOne(primaryKey, WriteContext.builder().build()))
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id, DELETE_OPERATION)))
                .ignoreElement();
    }

    /**
     * Database query operation.
     *
     * @param event    - Query event
     * @param schemaId - Schema ID
     * @return Query results
     */
    public Single<ReadResult> query(GenericTLObject event, String schemaId) {
        return Json.convertValue(event, Query.class)
                .flatMap(query -> validateQuerySchemaId(query, schemaId))
                .mapException(ex -> new IllegalArgumentException("schemaId and the event do not match"))
                .toSingle()
                .flatMap(query -> Observable.fromIterable(query.getPredicates())
                        .flatMapSingle(predicate -> Observable.fromIterable(predicate.getClauses())
                                .cast(Term.class)
                                .filter(clause -> !StringUtils.equals(clause.getSchemaId(), schemaId))
                                .toList())
                        .defaultIfEmpty(new ArrayList<>())
                        .flatMapSingle(x -> x.isEmpty()
                                ? context.worldview().tldb().query(query, ReadContext.builder().build())
                                : Single.error(new BadRequestException("schemaId and the event do not match")))
                        .firstOrError());
    }

    /**
     * Gets many documents from TLDB.
     * @param ids - The identifiers
     * @param schemaId - The schema ID
     * @return Get many results
     */
    public Single<ReadResult> getMany(List<String> ids, String schemaId) {
        return Single.just(ids)
                .map(
                        ign -> {
                            if (Optional.ofNullable(ids).isEmpty()) {
                                throw new IllegalArgumentException("'id' should not be null");
                            }

                            return ids.stream().map(id -> schemaId + SCHEMA_CONNECTOR + id)
                                    .collect(Collectors.toList());
                        }
                )
                .flatMap(primaryKeys ->
                        context.worldview().tldb().getMany(primaryKeys, ReadContext.builder().build()))
                .onErrorResumeNext(ex -> Single.error(handleError(ex,
                        Optional.ofNullable(ids).orElse(List.of()).toString(), GET_MANY_OPERATION)));
    }

    /**
     * Database query all operation.
     *
     * @param schemaId   - Schema ID
     * @param constant   - Constant type
     * @return Query results
     */
    public Single<ReadResult> queryAll(String schemaId, String constant) {
        return Single.just(schemaId)
                .map(sid -> Term.builder()
                        .setAttributeName("indexObjectType")
                        .setComparisonOperator(ComparisonOperator.EQ)
                        .setSchemaId(sid)
                        .setConstants(Lists.newArrayList(constant).toArray())
                        .build())
                .map(term -> Predicate.builder()
                        .setClauses(Lists.newArrayList(term))
                        .setLogicalOperator(LogicalOperator.TRUE)
                        .build())
                .map(predicate -> Query.builder()
                        .setPagingInfo("")
                        .setMaximumResults(1000)
                        .setKeyFormat(Query.KeyFormat.PRIMARY_KEY)
                        .addPredicate(predicate)
                        .build())
                .flatMap(query -> context.worldview().tldb().query(query, ReadContext.builder().build()));
    }

    private static Try<Query> validateQuerySchemaId(Query query, String schemaId) {
        return Try.ofNullable(query)
                .map(WvClientRx::extractAllTerms)
                .filter(val -> validateTermsSchemaId(val, schemaId))
                .map(terms -> query);
    }

    private static List<Term> extractAllTerms(Query query) {
        return query.getPredicates().stream()
                .map(WvClientRx::extractTerms)
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
    }

    private static List<Term> extractTerms(Predicate predicate) {
        return predicate.getClauses().stream()
                .map(clause -> {
                    if (clause instanceof Term) {
                        List<Term> list = new ArrayList<>();
                        list.add((Term) clause);
                        return list;
                    } else {
                        return extractTerms((Predicate) clause);
                    }
                })
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
    }

    private static boolean validateTermsSchemaId(List<Term> terms, String schemaId) {
        return terms.stream().allMatch(term -> schemaId.equals(term.getSchemaId()));
    }

    private static DnpException handleError(Throwable error, String value, String operation) {
        if (error instanceof NoSuchElementException || error instanceof NotFoundException) {
            return new BadRequestException("Failed operation " + operation + "on object [" + value
                    + "], Error: does not exist");
        } else {
            if (error.getCause() != null) {
                if (error.getCause() instanceof NoSuchElementException
                        || error.getCause() instanceof NotFoundException) {
                    return new BadRequestException("Failed operation " + operation + "on object [" + value
                            + "], Error: does not exist");
                }
            }
            return new InternalServerErrorException(
                    "Failed operation " + operation + "on [" + value + "], Error: " + error.getMessage(), error);
        }
    }
}
