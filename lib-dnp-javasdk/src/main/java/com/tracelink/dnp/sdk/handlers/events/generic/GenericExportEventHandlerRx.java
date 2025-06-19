package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadGatewayException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.fileimportexportmanager.exportoperationrequestmessagev1.FileImportExportManagerExportOperationRequestMessageV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.FileImportExportManagerSaveFileTransferHistoryResponseV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.MutateOperationResultEntryTypeDef;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryv1.FileImportExportManagerSaveFileTransferHistoryV1;
import com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class GenericExportEventHandlerRx extends GenericEventHandlerRx {
    private static final String FILENAME_TEMPLATE_WITH_OBJECTTYPE = "%s_export_%s.json";
    private static final String FILENAME_TEMPLATE_WITHOUT_OBJECTTYPE = "export_%s.json";
    private static final String DATE_FORMAT = "yyyyMMdd'T'HHmmss'Z'";
    private static final DateTimeFormatter DATE_TIME_FORMATTER =
            DateTimeFormatter.ofPattern(DATE_FORMAT).withZone(ZoneId.of("UTC"));

    static final String EXPORT_OPERATION_MESSAGE_SERVICE
            = "file-import-export-manager:export-operation-messageService";
    static final String EXPORT_OPERATION_MESSAGE_TYPE
            = "file-import-export-manager:export-operation-request:v1";
    static final String FILE_TRANSFER_HISTORY_EVENT
            = "file-import-export-manager:save-fileTransferHistory:v1";
    static final String FILE_MANAGER_APPNAME = "file-import-export-manager";
    static final String QUERY_REQUIRED = "Either queryString or objectIds must be provided.";
    static final String INVALID_DELAY = "Delay must be between 0 and 500ms";
    static final String RETURNED_FIELDS_REQUIRED = "Returned fields must be provided.";
    static final String PAGE_SIZE_INVALID = "Page size must be greater than zero.";
    static final String MAX_RESULTS_INVALID = "Max results must be greater than zero.";
    static final String BUSINESS_OBJECT_REQUIRED = "BaseBusinessObject and BusinessObject are required in the context.";
    static final String MESSAGE_FIELD = "message";
    static final String SUCCESS_MESSAGE = "Export queued successfully.";
    static final String DEFAULT_LUCENE_OPERATOR = "LUCENE_FTS";
    static final String DEFAULT_RETURNED_FIELDS = "*";
    private static final String NO_FILE_TRANSFER_HISTORY_ID =
            "Did not receive a fileTransferHistory ID from file-import-export-manager.";

    static Clock CLOCK = Clock.systemUTC();

    /**
     * Construct a new GenericAddAttachmentEventHandlerRx.
     *
     * @param dataObject    - Data object name
     */
    public GenericExportEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.EXPORT);
    }

    /**
     * Processes an export event by validating the input, initiating the export operation,
     * and returning a success message.
     *
     * @param context The DnpContextRx object containing the context information for the event.
     * @param event   The TLJsonObject containing the event data to be processed.
     * @return A Single GenericTLObject that, when subscribed to, will emit a TLJsonObject
     *         containing a success message if the export was queued successfully.
     */
    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx context, GenericTLObject event) {

        return Json.convertValue(event, com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data.class).toSingle()
                .flatMap(data -> validate(context, data))
                .flatMapCompletable(exportInput -> saveFileTransferHistory(context, exportInput)
                        .flatMapCompletable(fileTransferHistoryId ->
                                initiateExport(context, exportInput, fileTransferHistoryId)))
                .toSingleDefault(new GenericTLObject().with(MESSAGE_FIELD, SUCCESS_MESSAGE));
    }

    private Single<String> saveFileTransferHistory(
            DnpContextRx context, Data exportInput) {

        return Single.fromCallable(() -> new FileImportExportManagerSaveFileTransferHistoryV1()
                        .withActivity("EXPORT")
                        .withFileTransferName(exportInput.getExportName())
                        .withApplicationId(((DnpContextRxImpl) context).getModuleContext().getApplicationId())
                        .withServiceOrProcessNetworkId(StringUtils.isNotBlank(
                                context.headers().event().processNetworkId())
                                ? context.headers().event().processNetworkId()
                                : context.headers().event().serviceId()))
                .flatMap(request -> context.transport().events().send(
                                FILE_TRANSFER_HISTORY_EVENT, FILE_MANAGER_APPNAME,
                                request, FileImportExportManagerSaveFileTransferHistoryResponseV1.class)
                        .map(response -> response.getCreated().stream()
                                .map(MutateOperationResultEntryTypeDef::getId)
                                .findFirst()
                                .orElseThrow(() -> new BadGatewayException(NO_FILE_TRANSFER_HISTORY_ID)))
                        .doOnSuccess(fileTransferHistoryId -> {
                            context.log().addBusinessContext("fileTransferHistoryId",
                                    fileTransferHistoryId);
                            context.log().addBusinessContext("fileTransferName",
                                    request.getFileTransferName());
                        }));
    }

    /**
     * Initiates an export operation based on the provided export input data.
     * This method serializes the application data, creates an export operation request message,
     * and sends it to the appropriate message service.
     *
     * @param context The DnpContextRx object containing the context information for the export operation.
     * @param exportInput The Data object containing the export configuration and parameters.
     * @param fileTransferHistoryId The ID of the file transfer history record.
     * @return A Completable that completes when the export operation has been successfully initiated.
     *         If an error occurs during the process, the Completable will emit an error.
     */
    private Completable initiateExport(DnpContextRx context,
                                       com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data exportInput,
                                       String fileTransferHistoryId) {

        return serializeApplicationData(exportInput)
                .map(applicationData -> {
                    var exportMessage = new FileImportExportManagerExportOperationRequestMessageV1()
                            .withData(new com.tracelink.dnp.pojos
                                    .fileimportexportmanager.exportoperationrequestmessagev1.Data()
                                    .withFileTransferHistoryId(fileTransferHistoryId)
                                    .withExportName(exportInput.getExportName())
                                    .withFileName(computeFileName(context))
                                    .withTransformName(getTransformName(exportInput.getTransform()))
                                    .withTransformVersion(getTransformVersion(exportInput.getTransform()))
                                    .withObjectIds(exportInput.getObjectIds())
                                    .withQueryString(exportInput.getQueryString())
                                    .withSortString(exportInput.getSortString())
                                    .withReturnedFields(exportInput.getReturnedFields())
                                    .withPageSize(
                                            ObjectUtils.isNotEmpty(exportInput.getPageSize())
                                                    ? exportInput.getPageSize().intValue() : null
                                    )
                                    .withDelayMsecs(exportInput.getDelayMsecs().intValue())
                                    .withMaxResults(exportInput.getMaxResults().intValue())
                                    .withMessageServiceName(exportInput.getMessageServiceName())
                                    .withLuceneOperator(DEFAULT_LUCENE_OPERATOR)
                                    .withBaseBusinessObjectName(context.headers().event().baseObjectType())
                                    .withBusinessObjectName(context.headers().event().businessObject())
                                    .withApplicationData(applicationData)
                            );

                    return exportMessage;
                })
                .flatMapCompletable(request -> context.transport().messages().sendRequest(
                        EXPORT_OPERATION_MESSAGE_TYPE,
                        EXPORT_OPERATION_MESSAGE_SERVICE,
                        request));
    }


    /**
     * Serializes the additional properties of the export input data into a JSON string.
     *
     * This method takes the export input data and extracts its additional properties,
     * then encodes these properties into a JSON string format. This serialization
     * is typically used to prepare the application-specific data for transmission
     * or storage as part of the export operation.
     *
     * @param exportInput The Data object containing the export configuration and parameters,
     *                    including any additional properties to be serialized.
     * @return A Single that, when subscribed to, will emit a String containing the
     *         JSON representation of the additional properties from the export input.
     *         If the encoding process fails, the Single will emit an error.
     */
    Single<String> serializeApplicationData(com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data exportInput) {
        return Json.encode(exportInput.getAdditionalProperties()).toSingle();
    }

    /**
     * Extracts the name part from a transform string.
     *
     * This method attempts to parse the name from the given transform string.
     * It expects the name to be the part before the last colon in the string.
     * If the transform string does not contain a colon, the entire string is considered the name.
     *
     * @param transform The transform string from which to extract the name.
     *                  Expected format is "transformName:version" or just "transformName".
     * @return The extracted transform name if successful, or null if an error occurs during the extraction process.
     */
    String getTransformName(String transform) {
        return Try.of(() -> {
            if (transform.contains(":")) {
                return transform.substring(0, transform.lastIndexOf(':'));
            } else {
                return transform;
            }
        }).orElse((String) null);
    }

    /**
     * Extracts the version number from a transform string.
     *
     * This method attempts to parse the version number from the given transform string.
     * It expects the version to be the last part of the string, separated by a colon.
     * If the transform string does not contain a colon or the version cannot be parsed,
     * the method returns null.
     *
     * @param transform The transform string from which to extract the version.
     *                  Expected format is "transformName:version".
     * @return The parsed version number as an Integer if successful, or null if:
     *         - The transform string doesn't contain a colon
     *         - The part after the last colon cannot be parsed as an integer
     *         - Any other error occurs during the parsing process
     */
    Integer getTransformVersion(String transform) {
        return Try.of(() -> {
            if (transform.contains(":")) {
                return Integer.parseInt(transform.substring(transform.lastIndexOf(':') + 1));
            }
            return null;
        }).orElse((Integer) null);
    }

    /**
     * Computes a filename for the export operation based on the business object and current date.
     *
     * This method generates a filename using a predefined template, incorporating the business object name
     * from the context and the current date-time. If an error occurs during filename generation,
     * it falls back to a default filename.
     *
     * @param context The DnpContextRx object containing event information and headers.
     *                Used to retrieve the business object for the filename.
     * @return A String representing the computed filename for the export operation.
     *         If successful, the filename follows the pattern: "[businessObject]_export_[date].json".
     *         If an error occurs, it returns the default filename "export.json".
     */
    String computeFileName(DnpContextRx context) {
        return Try.of(() -> {
            var objectTypeName = Try.ofNullable(context.headers().event().businessObject()).orElse("");
            var parts = objectTypeName.split(":");
            if (parts.length > 1) {
                objectTypeName = parts[1];
            } else {
                objectTypeName = parts[0];
            }
            String datetime = DATE_TIME_FORMATTER.format(Instant.now(CLOCK));

            if (StringUtils.isNotBlank(objectTypeName))  {
                return String.format(FILENAME_TEMPLATE_WITH_OBJECTTYPE, objectTypeName, datetime);
            } else {
                return String.format(FILENAME_TEMPLATE_WITHOUT_OBJECTTYPE, datetime);
            }
        }).orElse("export.json");
    }

    /**
     * Validates the export input data for correctness and completeness.
     * This method performs several checks on the provided export input:
     * - Ensures either queryString or objectIds is provided, but not both.
     * - Validates and sets the delay value, defaulting to 100ms if not provided.
     * - If returned fields are not specified defaults to "*"
     * - verifies if page size is set then it's greater than zero.
     * - Verifies max results are set and greater than zero.
     *
     * @param context The DnpContextRx
     * @param exportInput The export input data to be validated.
     *                    This object contains all the necessary information for the export operation.
     * @return A Single emitting the validated exportInput object.
     *         If validation is successful, the original exportInput is returned, possibly with default values set.
     * @throws BadRequestException If any validation check fails, with a descriptive error message.
     */
    Single<com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data> validate(DnpContextRx context,
            com.tracelink.dnp.pojos.metadatamanager.exporttypedefv1.Data exportInput) {

        return Completable.fromAction(() -> {
            // validate business object is in the context
            validate(StringUtils.isNoneBlank(context.headers().event().businessObject(),
                    context.headers().event().baseObjectType()), BUSINESS_OBJECT_REQUIRED);

            //  validate query
            validate(ObjectUtils.isNotEmpty(exportInput.getObjectIds())
                    ^ StringUtils.isNotBlank(exportInput.getQueryString()), QUERY_REQUIRED);
            // validate delay
            if (ObjectUtils.isEmpty(exportInput.getDelayMsecs())) {
                exportInput.setDelayMsecs(100F);
            } else {
                validate(exportInput.getDelayMsecs() > 0
                        && exportInput.getDelayMsecs() <= 500,  INVALID_DELAY);
            }
            if (ObjectUtils.isNotEmpty(exportInput.getObjectIds())) {
                // set default returned fields if they are empty
                if (StringUtils.isEmpty(exportInput.getReturnedFields())) {
                    exportInput.setReturnedFields(DEFAULT_RETURNED_FIELDS);
                }
            } else {
                // validate required fields
                validate(StringUtils.isNotEmpty(exportInput.getReturnedFields()), RETURNED_FIELDS_REQUIRED);
                // validate page size
                validate(ObjectUtils.isNotEmpty(exportInput.getPageSize())
                        && exportInput.getPageSize() > 0, PAGE_SIZE_INVALID);
            }
            // validate max results
            validate(ObjectUtils.isNotEmpty(exportInput.getMaxResults())
                    && exportInput.getMaxResults() > 0, MAX_RESULTS_INVALID);
        })
        .andThen(Single.defer(() -> Single.just(exportInput)));
    }

    /**
     * Validates a condition and throws a BadRequestException if the condition is not met.
     *
     * @param passed       A boolean expression indicating successful criteria that needs to be met.
     * @param errorMessage A string containing the error message to be used if the validation fails.
     * @throws BadRequestException If the passed parameter is false, indicating a validation failure.
     */
    public void validate(boolean passed, String errorMessage) throws BadRequestException {
        if (!passed) {
            throw new BadRequestException(errorMessage);
        }
    }
}
