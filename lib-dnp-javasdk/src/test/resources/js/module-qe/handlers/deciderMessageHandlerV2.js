/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Incoming message
 */
function handleMessage(context, singleMessage) {
    console.log('***** SingleMessage.getPayload(): ' + JSON.stringify(singleMessage.getPayload()));
    console.log('***** SingleMessage..getPayloadWrapper().getPayload(): ' + JSON.stringify(singleMessage.getPayloadWrapper().getPayload()));
    console.log('***** SingleMessage.getContextVariables(): ' + JSON.stringify(singleMessage.getContextVariables()));
//    if ('{}' === JSON.stringify(singleMessage.getContextVariables())) {
//        throw new Error("Deserialized contextVariables are empty");
//    }
    const requestPayload = singleMessage.getPayload();
    const responsePayload = {
        "id": requestPayload.id,
        "name": requestPayload.name
    }
    const response = {
        "requestList": [
            {
                "messageService": "app-name:decider-service:v1",
                "messageType": singleMessage.getPayloadWrapper().getMessageType(),
                "payload": responsePayload
            }
        ],
        "factList": [
            {
                "messageType": "app-name:fact:v1",
                "payload": responsePayload,
                "messageOptions": {
                    "partitionGroupConfiguration": {
                        "partitionGroupName": "partitionGroupName",
                        "partitionKey": "partitionKey",
                        "failOnInvalidPartitionGroup": true
                    }
                }
            }
        ],
        "actionType": "SEND_REQUEST",
        "contextVariables": singleMessage.getContextVariables()
    };

    console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
    return response;
}