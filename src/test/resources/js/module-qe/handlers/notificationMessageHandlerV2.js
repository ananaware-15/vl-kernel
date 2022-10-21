/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Incoming message
 */
function handleMessage(context, singleMessage) {
    console.log('***** SingleMessage.getPayload(): ' + JSON.stringify(singleMessage.getPayload()));
    console.log('***** SingleMessage..getPayloadWrapper().getPayload(): ' + JSON.stringify(singleMessage.getPayloadWrapper().getPayload()));
    if ('{}' === JSON.stringify(singleMessage.getPayload())) {
        throw new Error("Deserialized payload are empty");
    }
    const requestPayload = singleMessage.getPayload();
    const responsePayload = {
        "id": requestPayload.id,
        "name": requestPayload.name
    };
    const response = {
        "requestList": [],
        "factList": [
            {
                "messageType": singleMessage.getPayloadWrapper().getMessageType(),
                "payload": responsePayload
            }
        ]
    };

    console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
    return response;
}