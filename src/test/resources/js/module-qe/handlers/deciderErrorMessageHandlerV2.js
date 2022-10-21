/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Incoming message
 */
function handleMessage(context, singleMessage) {
    console.log('***** SingleMessage.getPayload(): ' + JSON.stringify(singleMessage.getPayload()));
    console.log('***** SingleMessage..getPayloadWrapper().getMessageError(): ' + JSON.stringify(singleMessage.getPayloadWrapper().getMessageError()));
    const messageError = singleMessage.getPayloadWrapper().getMessageError();
    if ('{}' === JSON.stringify(messageError)) {
        throw new Error("Deserialized messageError is empty")
    }

    const payload = {
        "full": messageError,
        "errorCode": messageError.errorCode,
        "errorMessage": messageError.errorMessage,
        "errorArg": messageError.errorArgs.key1
    };

    const response = {
        "requestList": [{
            "messageService": "app-name:decider-service:v1",
            "messageType": singleMessage.getPayloadWrapper().getMessageType(),
            "payload": payload
        }],
        "factList": [],
        "actionType": "SEND_REQUEST"
    };

    console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
    return response;
}