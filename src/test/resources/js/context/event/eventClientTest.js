/**
 * Handle incoming event.
 * 
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {

    console.log('***** Hello from handleEvent: ' + event.message);

    var data = {
        'message': event.message + ":JS",
        'hello': event.hello
    };

    return context.transport().events().send("test:update-foo:v1", data)
        .then(function (resp) {
            console.log('***** Got response: ' + resp.message);
            resp.message = resp.message + ":THEN";
            return resp;
        })
        .catch(function (err) {
            console.log('***** Got error: ' + err.name + ' : ' + err.message);
            return err;
        })
}