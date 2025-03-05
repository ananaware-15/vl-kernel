/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} tlObject - Incoming message
 */
function handleMessage(context, singleMessage) {
    console.log('***** SingleMessage.getPayload(): ' + JSON.stringify(singleMessage.getPayload()));
        console.log('***** SingleMessage..getPayloadWrapper().getPayload(): ' + JSON.stringify(singleMessage.getPayloadWrapper().getPayload()));

        const requestPayload = singleMessage.getPayload();
        const responsePayload = {
            "id": requestPayload.id,
            "name": requestPayload.name
        }
        const response = {
            "messageType": 'app-name:activity-response:v1',
            "responsePayload": responsePayload
        };

        console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
        return response;
}

function doNothing() {
}

module.exports = {
    handleMessage: handleMessage,
    doNothing: doNothing
}
