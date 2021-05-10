package com.tracelink.dnp.sdk.handlers.events.generic;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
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
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Collectors;

class WvClientRx {

    private static final String SCHEMA_CONNECTOR = "#";

    private final DnpContextRx context;
    private final EventUtils.DataObjectEventType eventType;

    WvClientRx(DnpContextRx context, EventUtils.DataObjectEventType eventType) {
        this.context = context;
        this.eventType = eventType;
    }

    /**
     * Database create operation.
     *
     * @param jsonObject - Object to write, in JSON format
     * @return Object ID
     */
    public Single<String> create(String id, String jsonObject) {
        return Single.fromCallable(context.worldview()::tldb)
                .flatMap(cli -> cli.insertOne(jsonObject, WriteContext.builder().build()))
                .map(result -> result.documents().get(0))
                .map(entry -> entry.primaryKey().split(SCHEMA_CONNECTOR)[1])
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id, jsonObject)));
    }

    /**
     * Database update operation.
     *
     * @param jsonObject - Object to write, in JSON format
     * @return Object ID
     */
    public Single<String> update(String id, String jsonObject) {
        return Single.fromCallable(context.worldview()::tldb)
                .flatMap(cli -> cli.saveOne(jsonObject, WriteContext.builder().build()))
                .map(result -> result.documents().get(0))
                .map(entry -> entry.primaryKey().split(SCHEMA_CONNECTOR)[1])
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id, jsonObject)));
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
        return Single.fromCallable(context.worldview()::tldb)
                .flatMap(cli -> cli.getOne(primaryKey, ReadContext.builder().build()))
                .map(readResult -> readResult.documents().stream().findFirst())
                .map(Optional::get)
                .map(ReadResultEntry::payload)
                .map(Optional::get)
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id)));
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
        return Single.fromCallable(context.worldview()::tldb)
                .flatMap(cli -> cli.deleteOne(primaryKey, WriteContext.builder().build()))
                .onErrorResumeNext(ex -> Single.error(handleError(ex, id)))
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
     *
     * @param ids      - The identifiers
     * @param schemaId - The schema ID
     * @return Get many results
     */
    public Single<ReadResult> getMany(List<String> ids, String schemaId) {
        var primaryKeys = ids.stream().map(id -> schemaId + SCHEMA_CONNECTOR + id).collect(Collectors.toList());
        return context.worldview().tldb().getMany(primaryKeys, ReadContext.builder().build())
                .onErrorResumeNext(ex -> Single.error(handleError(ex, ids.toString())));
    }

    /**
     * Database query all operation.
     *
     * @param schemaId - Schema ID
     * @param constant - Constant type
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

    private DnpException handleError(Throwable ex, String value) {
        return handleError(ex, value, StringUtils.EMPTY);
    }

    private DnpException handleError(Throwable ex, String value, String data) {
        String prefix = "Failed " + eventType + " operation on [" + value + "], Error: ";

        DnpException dnpException;
        if (isNotFound(ex)) {
            dnpException = getNotFoundException(prefix, ex);
        } else if (ex instanceof DnpException) {
            dnpException = getDnpException(prefix, (DnpException) ex);
        } else {
            dnpException = new InternalServerErrorException(prefix + ex.getMessage(), ex);
        }

        String msg = dnpException.getMessage();
        if (StringUtils.isNotEmpty(data)) {
            msg += ", Data: " + data;
        }

        context.log().error(msg, ex);
        return dnpException;
    }

    private static boolean isNotFound(Throwable ex) {
        return exceptionMatchesNotFound(ex) || exceptionMatchesNotFound(ex.getCause());
    }

    private static boolean exceptionMatchesNotFound(Throwable ex) {
        return ex instanceof NoSuchElementException || ex instanceof NotFoundException;
    }

    private static DnpException getNotFoundException(String prefix, Throwable originalException) {
        return new BadRequestException(prefix + "Object not found", originalException);
    }

    private static DnpException getDnpException(String prefix, DnpException ex) {
        return Try.of(() -> {
            Map<String, String> errorArgs = ex.getErrorArgs();
            if (MapUtils.isEmpty(errorArgs)) {
                var constructor = ex.getClass().getConstructor(String.class, Throwable.class);
                return constructor.newInstance(prefix + ex.getMessage(), ex.getCause());
            } else {
                return ex;
            }
        }).orElse(ex);
    }
}
