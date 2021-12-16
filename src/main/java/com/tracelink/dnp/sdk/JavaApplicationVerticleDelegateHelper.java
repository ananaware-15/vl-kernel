package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.appregister.JsModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.JsScanRecord;
import com.tracelink.dnp.sdk.appregister.ProxyEventScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.models.js.HandlerInfo;
import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.utils.TransitionKey;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.function.Function;

class JavaApplicationVerticleDelegateHelper {

    /**
     * Load schemas from JAR file and install into cache.
     *
     * @param moduleContext - Module context
     * @param scanRecords   - App module scan records
     * @param vertx         - Vertx instance
     * @param type          - Delegate type
     * @param logger        - Context logger
     * @return Completable
     */
    static Completable loadSchemasToCacheRepo(ModuleContext moduleContext,
                                              List<ScanRecord> scanRecords,
                                              Vertx vertx,
                                              ApplicationVerticleType type,
                                              ContextLogger logger) {
        return Observable.fromIterable(scanRecords)
                .flatMapSingle(record -> getScanRecordClass(record, logger))
                .flatMapCompletable(clazz -> SchemasRepo.getInstance(vertx, logger)
                        .loadJarSchemasToCacheRepo(moduleContext, clazz)
                        .doOnSuccess(schemasForApp ->
                                logger.info("{} schemas loaded for app:{} from {} module:{}",
                                        schemasForApp.size(), moduleContext.getAppName(),
                                        type, moduleContext.getModuleName()
                                )
                        ).doOnError(ex -> logger.error("Failed to load " + type + " schemas", ex))
                        .ignoreElement()
                ).doOnError(ex -> logger.error("Failed " + type + " schema loading", ex));
    }

    /**
     * Create a new Application Module holder.
     *
     * @param scanRecord     - Scan record
     * @param logger         - Context logger
     * @param appModuleClass - Application Module class
     * @param holderMapper   - Function to create holder
     * @param <T>            - Application Module type
     * @return New Application Module holder
     */
    static <T> Single<TLApplicationModuleHolder> createModule(
            ScanRecord scanRecord,
            ContextLogger logger,
            Class<T> appModuleClass,
            Function<T, TLApplicationModuleHolder> holderMapper) {

        return getScanRecordClass(scanRecord, logger)
                .flatMap(clazz -> Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                        .map(appModuleClass::cast)
                        .doOnError(ex -> logger.error("The class " + clazz.getSimpleName()
                                + " is not a valid " + appModuleClass.getSimpleName(), ex))
                        .map(holderMapper::apply));
    }

    /**
     * Create a new Event Processor.
     *
     * @param scanRecord   - Scan record
     * @param logger       - Context logger
     * @param handlerClass - Event handler class
     * @param procMapper   - Function to create processor
     * @param <T>          - Event handler type
     * @return New TLEventProcessor
     */
    static <T> Single<TLEventProcessor> createEventProcessor(
            ScanRecord scanRecord,
            ContextLogger logger,
            Class<T> handlerClass,
            Function<T, Single<? extends TLEventProcessor>> procMapper) {

        return getScanRecordClass(scanRecord, logger)
                .flatMap(clazz -> Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                        .map(handlerClass::cast)
                        .doOnError(ex -> logger.error("The class " + clazz.getSimpleName()
                                + " is not a valid " + handlerClass.getSimpleName(), ex))
                        .flatMap(procMapper::apply));
    }

    /**
     * Create a new Message Processor.
     *
     * @param scanRecord - Scan record
     * @param logger     - Context logger
     * @param procMapper - Function to create processor
     * @return New TLMessageProcessor
     */
    static Single<TLMessageProcessor> createMessageProcessor(
            ScanRecord scanRecord,
            ContextLogger logger,
            Function<Object, Single<? extends TLMessageProcessor>> procMapper) {

        return getScanRecordClass(scanRecord, logger)
                .flatMap(clazz -> Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                        .doOnError(ex -> logger.error("The class " + clazz.getSimpleName()
                                + " is not a valid Message Processor", ex))
                        .flatMap(procMapper::apply));
    }

    /**
     * Create a new Transition Key (worlflow condition/transition).
     *
     * @param scanRecord - Scan record
     * @param logger     - Context logger
     * @param keyMapper  - Function to create key
     * @return Pair of TransitionKey and Object (new instance of scan record class)
     */
    static Single<Pair<TransitionKey, Object>> createTransitionKey(
            ScanRecord scanRecord,
            ContextLogger logger,
            Function<Class<?>, TransitionKey> keyMapper) {

        return getScanRecordClass(scanRecord, logger)
                .flatMap(clazz -> Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                        .doOnError(ex -> logger.error("Failed to create new instance of class"
                                + clazz.getSimpleName()))
                        .map(obj -> Pair.of(keyMapper.apply(clazz), obj)));
    }

    private static Single<? extends Class<?>> getScanRecordClass(ScanRecord scanRecord, ContextLogger logger) {
        if (scanRecord instanceof JsScanRecord) {
            return getScanRecordClass((JsScanRecord<?>) scanRecord, logger);
        } else if (scanRecord instanceof JsModuleScanRecord) {
            return getScanRecordClass((JsModuleScanRecord) scanRecord, logger);
        } else {
            return Single.error(new IllegalArgumentException("Unknown ScanRecord type: "
                    + scanRecord.getClass().getName()));
        }
    }

    private static Single<? extends Class<?>> getScanRecordClass(JsScanRecord<?> scanRecord, ContextLogger logger) {
        return Single.just(scanRecord)
                .map(JsScanRecord::getHandlerInfo)
                .map(HandlerInfo::getHandler)
                .map(Class::forName)
                .doOnError(ex -> logger.error("Failed to create class from ScanRecord " + scanRecord, ex));
    }

    private static Single<? extends Class<?>> getScanRecordClass(JsModuleScanRecord scanRecord, ContextLogger logger) {
        return Single.just(scanRecord)
                .map(JsModuleScanRecord::getModuleAnnotation)
                .map(ModuleInformation::getModuleFileName)
                .map(Class::forName)
                .doOnError(ex -> logger.error("Failed to create class from ScanRecord " + scanRecord, ex));
    }
}
