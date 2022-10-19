/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Incoming message
 */
function handleMessage(context, singleMessage) {
  console.log('***** SingleMessage.getPayload(): ' + JSON.stringify(singleMessage.getPayload()));

  const response = {
    "requestList": [],
    "factList": [
      {
        "messageType": singleMessage.getPayloadWrapper().getMessageType(),
        "payload": singleMessage.getPayload()
      }
    ]
  };

  console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
  return response;
}