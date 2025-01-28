/**
 * Handle incoming event.
 * 
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event.message);

    var data = {
        'message': event.message + ':JS',
        'hello': event.hello
    };

    return context.transport().events().send('foo:foo-bar:v1', data)
        .then(function (resp) {
            console.log('***** Got response: ' + resp.message);
            if (resp.message.startsWith('throwThen')) {
                throw new Error('Bad request');
            }

            resp.message = resp.message + ':THEN';
            return resp;
        })
        .catch(function (err) {
            console.log('***** Got error: ' + err.name + ' : ' + err.message);
            throw err;
        })
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEventForApp(context, event) {
    console.log('***** Hello from handleEventForApp: ' + event.message);

    var data = {
        'message': event.message + ':JS',
        'hello': event.hello
    };

    return context.transport().events().send('foo:foo-bar:v1', 'myapp', data)
        .then(function (resp) {
            console.log('***** Got response: ' + resp.message);
            if (resp.message.startsWith('throwThen')) {
                throw new Error('Bad request');
            }

            resp.message = resp.message + ':THEN';
            return resp;
        })
        .catch(function (err) {
            console.log('***** Got error: ' + err.name + ' : ' + err.message);
            throw err;
        })
}

function handleBroadcast(context, event) {
    console.log('***** Hello from handleBroadcast: ' + event.message);

    var data = {
        'message': event.message + ':JS',
        'hello': event.hello
    };

    return context.transport().events().broadcast('foo:foo-bar:v1', 'myapp', data)
        .then(function () {
            console.log('***** Broadcast complete');
            return {};
        })
        .catch(function (err) {
            console.log('***** Got error: ' + err.name + ' : ' + err.message);
            throw err;
        })
}
