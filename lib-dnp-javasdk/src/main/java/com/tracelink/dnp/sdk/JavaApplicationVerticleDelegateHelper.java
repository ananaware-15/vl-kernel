package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.appregister.HandlerScanRecord;
import com.tracelink.dnp.sdk.appregister.JavaClassScanRecord;
import com.tracelink.dnp.sdk.appregister.ModuleScanRecord;
import com.tracelink.dnp.sdk.appregister.ScanRecord;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.exceptions.TlInstantiationException;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.models.moduledef.HandlerInfo;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.List;
import java.util.function.Function;

class JavaApplicationVerticleDelegateHelper {

    private final ClassLoader classLoader;

    JavaApplicationVerticleDelegateHelper(ClassLoader classLoader) {
        this.classLoader = classLoader;
    }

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
    Completable loadSchemasToCacheRepo(ModuleContext moduleContext,
                                       List<ScanRecord> scanRecords,
                                       Vertx vertx,
                                       ApplicationVerticleType type,
                                       ContextLogger logger) {
        return Observable.fromIterable(scanRecords)
                .flatMapSingle(record -> getScanRecordClass(record).toSingle())
                .flatMapCompletable(clazz -> SchemasRepo.getInstance(vertx, logger)
                        .loadJarSchemasToCacheRepo(moduleContext, clazz)
                        .doOnSuccess(schemasForApp -> {
                            logger.info("usharma schemas loaded for app: " + schemasForApp);
                            logger.info("{} schemas loaded for app:{} from {} module:{}",
                                    schemasForApp.size(), moduleContext.getAppName(),
                                    type, moduleContext.getModuleName());
                        })
                        .doOnError(ex -> logger.error("Failed to load " + type + " schemas", ex))
                        .ignoreElement())
                .doOnError(ex -> logger.error("Failed " + type + " schema loading", ex));
    }

    /**
     * Create a new Application Module holder.
     *
     * @param scanRecord     - Scan record
     * @param appModuleClass - Application Module class
     * @param holderMapper   - Function to create holder
     * @param <T>            - Application Module type
     * @return New Application Module holder
     */
    <T> Single<TLApplicationModuleHolder> createModule(
            ScanRecord scanRecord,
            Class<T> appModuleClass,
            Function<T, TLApplicationModuleHolder> holderMapper) {

        return getScanRecordClass(scanRecord)
                .flatMap(clazz -> createObjectAndCast(clazz, appModuleClass))
                .toSingle()
                .map(holderMapper::apply);
    }

    /**
     * Create a new Event Processor.
     *
     * @param scanRecord   - Scan record
     * @param handlerClass - Event handler class
     * @param procMapper   - Function to create processor
     * @param <T>          - Event handler type
     * @return New TLEventProcessor
     */
    <T> Single<TLEventProcessor> createEventProcessor(
            ScanRecord scanRecord,
            Class<T> handlerClass,
            Function<T, Single<? extends TLEventProcessor>> procMapper) {

        return getScanRecordClass(scanRecord)
                .flatMap(clazz -> createObjectAndCast(clazz, handlerClass))
                .toSingle()
                .flatMap(procMapper::apply);
    }

    /**
     * Create a new Message Processor.
     *
     * @param scanRecord - Scan record
     * @param procMapper - Function to create processor
     * @return New TLMessageProcessor
     */
    Single<TLMessageProcessor> createMessageProcessor(
            ScanRecord scanRecord,
            Function<Object, Single<? extends TLMessageProcessor>> procMapper) {

        return getScanRecordClass(scanRecord)
                .flatMap(JavaApplicationVerticleDelegateHelper::createObject)
                .toSingle()
                .flatMap(procMapper::apply);
    }

    /**
     * Create a new Transition Object (workflow condition/transition).
     *
     * @param scanRecord - Scan record
     * @param logger     - Context logger
     * @return Transition Object (new instance of scan record class)
     */
    Object createTransitionObject(ScanRecord scanRecord, ContextLogger logger) {
        return getScanRecordClass(scanRecord)
                .flatMap(JavaApplicationVerticleDelegateHelper::createObject)
                .onFailure(ex -> logger.error("Failed to create transition object", ex))
                .getOrElseGet(ex -> null);
    }

    private Try<? extends Class<?>> getScanRecordClass(ScanRecord scanRecord) {
        if (scanRecord instanceof HandlerScanRecord) {
            return getScanRecordClass((HandlerScanRecord<?>) scanRecord);
        } else if (scanRecord instanceof ModuleScanRecord) {
            return getScanRecordClass((ModuleScanRecord) scanRecord);
        } else if (scanRecord instanceof JavaClassScanRecord) {
            JavaClassScanRecord javaClassScanRecord = (JavaClassScanRecord) scanRecord;
            return Try.ofNullable(javaClassScanRecord.getAnnotatedClass());
        } else {
            return Try.failure(new IllegalArgumentException("Unknown ScanRecord type: "
                    + scanRecord.getClass().getName()));
        }
    }

    private Try<? extends Class<?>> getScanRecordClass(HandlerScanRecord<?> scanRecord) {
        return Try.ofNullable(scanRecord)
                .map(HandlerScanRecord::getHandlerInfo)
                .map(HandlerInfo::getHandler)
                .mapTry(classLoader::loadClass)
                .mapException(ex ->
                        new IllegalStateException("Failed to create class from ScanRecord " + scanRecord, ex));
    }

    private Try<? extends Class<?>> getScanRecordClass(ModuleScanRecord scanRecord) {
        return Try.ofNullable(scanRecord)
                .map(ModuleScanRecord::getModuleAnnotation)
                .map(ModuleInformation::getModuleFileName)
                .mapTry(classLoader::loadClass)
                .mapException(ex ->
                        new IllegalStateException("Failed to create class from ScanRecord " + scanRecord, ex));
    }

    private static <T> Try<T> createObject(Class<T> clazz) {
        return Try.of(() -> clazz.getDeclaredConstructor().newInstance())
                .mapException(ex ->
                        new TlInstantiationException("Failed to create new instance of class " + clazz.getSimpleName(),
                                ex));
    }

    private static <T> Try<T> createObjectAndCast(Class<?> clazz, Class<T> cast) {
        return createObject(clazz)
                .flatMap(obj -> Try.of(() -> cast.cast(obj))
                        .mapException(ex -> new ReflectiveOperationException("The class " + clazz.getSimpleName()
                                + " is not a valid " + cast.getSimpleName(), ex)));
    }
}
