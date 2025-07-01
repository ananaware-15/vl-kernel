package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCreateEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDownloadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericUpdateEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericCloneEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericDeleteEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericImportEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericExportEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericAddAttachmentEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBrowseEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericBulkReadEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericQueryEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericIdentityEventHandlerRx;
import com.tracelink.dnp.sdk.module.TLApplicationModuleHelper;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.ListUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.EventUtils.constructRequestEvent;
import static com.tracelink.dnp.sdk.utils.EventUtils.getEventType;

class DefaultEventHandlerRegistrant {

    private final JsonObject config;
    private final List<InternalDelegate> delegates;
    private final ContextLogger logger;
    private DnpApplicationVerticleDelegateRx delegateRx;
    private List<String> dataObjects;
    private List<String> existingEvents;

    /**
     * Construct DefaultEventHandlerRegistrant.
     *
     * @param config    - Module config
     * @param delegates - List of application verticle delegates
     * @param logger    - Context logger
     */
    DefaultEventHandlerRegistrant(JsonObject config, List<InternalDelegate> delegates, ContextLogger logger) {
        this.config = config;
        this.delegates = delegates;
        this.logger = logger;
    }

    /**
     * Register any missing handlers.
     *
     * @return Completable
     */
    Completable registerHandlers() {
        logger.debug("Starting process to register default event handlers");
        return findDelegateRx()
                .flatMap(this::collectDataObjects)
                .toMaybe()
                .ignoreElement()
                .andThen(Completable.defer(this::collectEvents))
                .andThen(Completable.defer(this::registerMissingEventHandlers))
                .doOnError(ex -> logger.error("Failed to register default event handlers", ex));
    }

    private Try<DnpApplicationVerticleDelegateRx> findDelegateRx() {
        var optionalDel = delegates.stream()
                .filter(delegate -> delegate instanceof DnpApplicationVerticleDelegateRx)
                .findFirst();

        return Try.fromOptional(optionalDel)
                .map(DnpApplicationVerticleDelegateRx.class::cast);
    }

    private Try<List<String>> collectDataObjects(DnpApplicationVerticleDelegateRx delegateRx) {
        return Try.ofNullable(delegateRx)
                .peek(this::setDelegateRx)
                .map(x -> delegates.stream()
                        .map(delegate -> delegate.appModules)
                        .flatMap(Collection::stream)
                        .map(TLApplicationModuleHelper::holder)
                        .map(TLApplicationModuleHolder::dataObjects)
                        .flatMap(Collection::stream)
                        .collect(Collectors.toList()))
                .onSuccess(this::setDataObjects);
    }

    private Completable collectEvents() {
        return Maybe.fromCallable(() -> delegates.stream()
                .map(delegate -> delegate.eventProcessors)
                .flatMap(Collection::stream)
                .map(TLEventProcessor::getInput)
                .collect(Collectors.toList()))
                .doOnSuccess(this::setExistingEvents)
                .ignoreElement();
    }

    private Completable registerMissingEventHandlers() {
        return Single.just(dataObjects)
                .flatMapCompletable(dataObjs -> Observable.fromIterable(dataObjs)
                        .flatMapCompletable(dataObj -> findMissingEventHandlers(dataObj, existingEvents)
                                .flatMapCompletable(events -> registerEventHandlers(dataObj, events))));
    }

    private Maybe<List<DataObjectEventType>> findMissingEventHandlers(String dataObject, List<String> existing) {
        return Maybe.fromCallable(() -> {
            List<String> dataObjectEvents = Arrays.stream(DataObjectEventType.values())
                    .map(et -> constructRequestEvent(dataObject, et))
                    .filter(StringUtils::isNotEmpty)
                    .collect(Collectors.toList());

            return ListUtils.subtract(dataObjectEvents, existing);
        }).filter(CollectionUtils::isNotEmpty)
                .doOnSuccess(eventNames -> logger.info("[{}] is missing event handlers {}, attempting auto-create",
                        dataObject, eventNames))
                .map(this::mapEventNameToType);
    }

    private List<DataObjectEventType> mapEventNameToType(List<String> eventNames) {
        return eventNames.stream()
                .map(name -> getEventType(name).getOrElseGet(ex -> null))
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    private Completable registerEventHandlers(String dataObject, List<DataObjectEventType> events) {
        return Single.just(events)
                .flatMapCompletable(eventTypes -> Observable.fromIterable(eventTypes)
                        .flatMapCompletable(event -> registerEventHandler(dataObject, event)));
    }

    private Completable registerEventHandler(String dataObject, DataObjectEventType eventType) {

        return Maybe.fromCallable(() -> {
            GenericEventHandlerRx handler = null;
            switch (eventType) {
                case CREATE:
                    handler = new GenericCreateEventHandlerRx(dataObject);
                    break;

                case READ:
                    handler = new GenericReadEventHandlerRx(dataObject);
                    break;

                case UPDATE:
                    handler = new GenericUpdateEventHandlerRx(dataObject);
                    break;

                case DELETE:
                    handler = new GenericDeleteEventHandlerRx(dataObject);
                    break;

                case QUERY:
                    handler = new GenericQueryEventHandlerRx(dataObject);
                    break;

                case BROWSE:
                    handler = new GenericBrowseEventHandlerRx(dataObject);
                    break;

                case BULK_READ:
                    handler = new GenericBulkReadEventHandlerRx(dataObject);
                    break;

                case IDENTITY:
                    handler = new GenericIdentityEventHandlerRx(dataObject);
                    break;

                case DOWNLOAD_ATTACHMENT:
                    handler = new GenericDownloadEventHandlerRx(dataObject);
                    break;

                case ADD_ATTACHMENT:
                    handler = new GenericAddAttachmentEventHandlerRx(dataObject);
                    break;

                case EXPORT:
                    handler = new GenericExportEventHandlerRx(dataObject);
                    break;

                case IMPORT:
                    handler = new GenericImportEventHandlerRx(dataObject);
                    break;

                case CLONE:
                    handler = new GenericCloneEventHandlerRx(dataObject);
                    break;

                default:
                    logger.warn("Unknown data object event type {}, ignoring", eventType);
                    break;
            }

            return handler;
        }).flatMapCompletable(handler -> delegateRx.createAndRegisterGenericEventProcessor(handler, config));
    }

    private void setDelegateRx(DnpApplicationVerticleDelegateRx delegateRx) {
        logger.debug("Found DnpApplicationVerticleDelegateRx");
        this.delegateRx = delegateRx;
    }

    private void setDataObjects(List<String> dataObjects) {
        logger.debug("Application data objects: {}", dataObjects);
        this.dataObjects = dataObjects;
    }

    private void setExistingEvents(List<String> existingEvents) {
        logger.debug("Existing events: {}", existingEvents);
        this.existingEvents = existingEvents;
    }
}
