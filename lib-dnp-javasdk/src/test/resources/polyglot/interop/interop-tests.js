function testMapAccess(ctx) {
    const map = ctx.getMap();
    map.forEach((val, key) => ctx.log(`${key} = ${val}`));

    return {
        mapJson: JSON.stringify([...map])
    };
}

function testNullAndUndefined(ctx) {
    const data = {
        name: 'testNullAndUndefined',
        index: 5,
        isNull: null,
        isUndefined: undefined,
        data: {
            id: '0123456789',
            valid: true,
            isNull: null,
            isUndefined: undefined,
            array: [{
              name: 'testNullAndUndefined-0',
              isNull: null,
              isUndefined: undefined
            }]
        }
    };

    ctx.setData(data);
    return data;
}

function testObjectAssign(ctx, event) {
    const data = ctx.getData();
    return Object.assign(event.payload, data);
}

function testJavaScriptNative(ctx, event) {
    const data = event.data;
    const arrayMap = data.values.filter((num) => num % 2 == 0).map((num) => num + 100);
    data.documents.forEach(doc => ctx.log(`doc = ${doc.idx} | ${doc.name} | ${doc.id}`));

    const docMap = data.documentMap;
    for (const [key, value] of Object.entries(docMap)) {
        ctx.log(`entry = ${key} > ${JSON.stringify(value)}`);
    }

    return {
        arrayMap: arrayMap,
        arrayStr: arrayMap.join('-'),
        objKeys: Object.keys(data),
        hasOwnId: data.hasOwnProperty('id') ? data.id : '--'
    };
}

function testJsonStringify(ctx, event) {
    const payload = event.payload;
    const stringify = JSON.stringify(payload);

    payload.data.complianceReportRecord.complianceReportsQueryStatusRequestResponse = [{
        "reportRequestDocumentIdentifier": "18763130-0f13-4879-a157-bd02195077c4",
        "reportRequestRetryCounter": 0,
        "reportRequestS3FileDisplayName": "RU_UtilisationQueryRequestFile_u653c0ba-b0c0-4831-bdb0-97025d7d0fc8_0",
        "reportRequestS3FileIdentifier": "TransformedObject/networkNodeId=24040218-bd94-4628-840d-a568b339543c/eventCorrelationIdentifier=c653c0ba-b0c0-4831-bdb0-97025d7d0fc8/reportType=UtilisationReport/reportRecordId=u653c0ba-b0c0-4831-bdb0-97025d7d0fc8/GovernmentRequestFiles/u653c0ba-b0c0-4831-bdb0-97025d7d0fc8_0_QUERY_REQUEST",
        "reportRequestTimestamp": 0,
        "reportResponseAdditionalInformation": [
        ],
        "reportResponseCode": "200",
        "reportResponseDescription": "Report receipt response received as SUCCESS",
        "reportResponseS3FileDisplayName": "RU_UtilisationQueryResponseFile_u653c0ba-b0c0-4831-bdb0-97025d7d0fc8_0",
        "reportResponseS3FileIdentifier": "TransformedObject/networkNodeId=24040218-bd94-4628-840d-a568b339543c/eventCorrelationIdentifier=c653c0ba-b0c0-4831-bdb0-97025d7d0fc8/reportType=UtilisationReport/reportRecordId=u653c0ba-b0c0-4831-bdb0-97025d7d0fc8/GovernmentResponse/u653c0ba-b0c0-4831-bdb0-97025d7d0fc8_0_QUERY_RESPONSE",
        "reportResponseStatus": "ACCEPTED",
        "reportResponseStatusType": "SUCCESS",
        "reportResponseTimestamp": 1716274096286
    }];

    let response = payload.data.complianceReportRecord.complianceReportsRequestResponse[0];
    response = {
        ...response,
        processingCompleted: true,
        reportRequestDocumentIdentifier: '18763130-0f13-4879-a157-bd02195077c4',
        reportRequestRetryCounter: 0,
        reportRequestTimestamp: 0,
        reportResponseAdditionalInformation: [],
        reportResponseCode: '200',
        reportResponseDescription: 'Report submitted, received OMS id and Report id',
        reportResponseS3FileDisplayName: 'RU_UtilisationResponseFile_u653c0ba-b0c0-4831-bdb0-97025d7d0fc8_0',
        reportResponseS3FileIdentifier: 'TransformedObject/networkNodeId=24040218-bd94-4628-840d-a568b339543c/eventCorrelationIdentifier=c653c0ba-b0c0-4831-bdb0-97025d7d0fc8/reportType=UtilisationReport/reportRecordId=u653c0ba-b0c0-4831-bdb0-97025d7d0fc8/GovernmentResponse/u653c0ba-b0c0-4831-bdb0-97025d7d0fc8_0_SUBMISSION_RESPONSE',
        reportResponseStatus: 'SUCCESS',
        reportResponseTimestamp: 1716274094993
    };

    payload.data.complianceReportRecord.reportSummary.orderManagementSystemIdentifier = '6d142d17-ef83-4f61-8148-6f71f798422b';

    const stringify2 = JSON.stringify(payload);

    return {
        stringify: stringify,
        stringify2: stringify2
    };
}

module.exports = {
    testMapAccess,
    testNullAndUndefined,
    testObjectAssign,
    testJavaScriptNative,
    testJsonStringify
};
