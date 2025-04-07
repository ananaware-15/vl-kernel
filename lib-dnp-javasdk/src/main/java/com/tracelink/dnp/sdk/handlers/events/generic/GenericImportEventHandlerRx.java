package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadGatewayException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.pojos.fileimportexportmanager.importfileoperationrequestv1.FileImportExportManagerImportFileOperationRequestV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.FileImportExportManagerSaveFileTransferHistoryResponseV1;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryresponsev1.MutateOperationResultEntryTypeDef;
import com.tracelink.dnp.pojos.fileimportexportmanager.savefiletransferhistoryv1.FileImportExportManagerSaveFileTransferHistoryV1;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import com.tracelink.dnp.pojos.metadatamanager.importtypedefv1.Data;
import org.apache.commons.lang3.StringUtils;

public class GenericImportEventHandlerRx extends GenericEventHandlerRx {

    private static final String IMPORT_OPERATION_REQUEST_MESSAGE_SERVICE =
            "file-import-export-manager:import-operation-request-messageService";
    private static final String IMPORT_OPERATION_REQUEST_MESSAGE_TYPE =
            "file-import-export-manager:import-operation-request:v1";
    static final String FILE_TRANSFER_HISTORY_EVENT
            = "file-import-export-manager:save-fileTransferHistory:v1";
    static final String FILE_MANAGER_APPNAME = "file-import-export-manager";
    private static final String NO_FILE_TRANSFER_HISTORY_ID =
            "Did not receive a fileTransferHistory ID from file-import-export-manager.";

    /**
     * Construct a new GenericAddAttachmentEventHandlerRx.
     *
     * @param dataObject - Data object name
     */
    public GenericImportEventHandlerRx(String dataObject) {
        super(dataObject, EventUtils.DataObjectEventType.IMPORT);
    }

    @Override
    public Single<GenericTLObject> processEvent(DnpContextRx dnpContextRx, GenericTLObject event) {
        return Json.convertValue(event, Data.class).toSingle()
                .flatMap(importInput -> validateAndConstructRequest(importInput)
                        .flatMap(importRequest -> saveFileTransferHistory(dnpContextRx, importInput)
                                .map(fileTransferHistoryId -> importRequest.withData(importRequest.getData()
                                        .withFileTransferHistoryId(fileTransferHistoryId))))
                        .flatMapCompletable(importRequest -> dnpContextRx.transport().messages().sendRequest(
                                IMPORT_OPERATION_REQUEST_MESSAGE_TYPE,
                                IMPORT_OPERATION_REQUEST_MESSAGE_SERVICE,
                                importRequest))
                        .toSingleDefault(new GenericTLObject()
                                .with("isAsync", true)
                                .with("mutateMessage", "Import requested successfully.")));
    }

    private Single<String> saveFileTransferHistory(DnpContextRx context, Data importInput) {

        return Single.fromCallable(() -> new FileImportExportManagerSaveFileTransferHistoryV1()
                        .withActivity("IMPORT")
                        .withFileTransferName(importInput.getImportName())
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

    private Single<FileImportExportManagerImportFileOperationRequestV1> validateAndConstructRequest(Data data) {
        String transform = data.getTransform();

        boolean isB2bSet = StringUtils.isNotBlank(data.getB2bTransactionTypeName());
        boolean isMessageServiceSet = StringUtils.isNotBlank(data.getMessageServiceName());

        if (isB2bSet == isMessageServiceSet) {
            return Single.error(new BadRequestException(
                    "Exactly one of b2bTransactionTypeName or messageServiceName must be specified."));
        }

        String transformName;
        Integer transformVersion;

        if (StringUtils.isNotBlank(transform)) {
            transformName = getTransformName(transform);
            transformVersion = getTransformVersion(transform);
        } else {
            transformVersion = null;
            transformName = null;
        }

        return serializeApplicationData(data)
                .map(applicationData -> new FileImportExportManagerImportFileOperationRequestV1()
                .withData(new com.tracelink.dnp.pojos.fileimportexportmanager.importfileoperationrequestv1.Data()
                        .withTransformName(transformName)
                        .withTransformVersion(transformVersion)
                        .withB2bTransactionTypeName(data.getB2bTransactionTypeName())
                        .withMessageServiceName(data.getMessageServiceName())
                        .withImportFile(data.getImportFile())
                        .withImportName(data.getImportName())
                        .withObjectIds(data.getObjectIds())
                        .withApplicationData(applicationData)));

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
     * Serializes the additional properties of the import input data into a JSON string.
     *
     * This method takes the import input data and extracts its additional properties,
     * then encodes these properties into a JSON string format. This serialization
     * is typically used to prepare the application-specific data for transmission
     * or storage as part of the import operation.
     *
     * @param importInput The Data object containing the import configuration and parameters,
     *                    including any additional properties to be serialized.
     * @return A Single that, when subscribed to, will emit a String containing the
     *         JSON representation of the additional properties from the import input.
     *         If the encoding process fails, the Single will emit an error.
     */
    Single<String> serializeApplicationData(com.tracelink.dnp.pojos.metadatamanager.importtypedefv1.Data importInput) {
        return Json.encode(importInput.getAdditionalProperties()).toSingle();
    }

}
