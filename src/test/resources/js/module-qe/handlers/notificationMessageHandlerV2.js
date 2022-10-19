/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Incoming message
 */
function handleMessage(context, singleMessage) {
  console.log('***** Context: ' + context);
  console.log('***** SingleMessage: ' + singleMessage);

  var response;
  var messageType = singleMessage.getPayloadWrapper().getMessageType();
  response = {
    "requestList": [],
    "factList": [
      {
        "messageType": messageType,
        "payload": singleMessage.getPayload()
      }
    ]
  };

  console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
  return response;
}
