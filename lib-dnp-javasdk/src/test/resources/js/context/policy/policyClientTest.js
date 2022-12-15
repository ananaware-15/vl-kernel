/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    console.log('Hello from handleEvent: ' + event.message);

    return context.policy().verify(event.message)
        .then(function (result) {
            console.log('Policy verified: ' + result);
            return {
                'verified': result
            };
        })
        .catch(function (err) {
            console.log('Got error: ' + err.name + ' : ' + err.message);
            throw err;
        });
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEventForData(context, event) {
    console.log('Hello from handleEventForData: ' + event.message);

    var data = {
        'policyInfo': event.hello
    };

    return context.policy().verify(event.message, data)
        .then(function (result) {
            console.log('Policy verified: ' + result);
            return {
                'verified': result
            };
        })
        .catch(function (err) {
            console.log('Got error: ' + err.name + ' : ' + err.message);
            throw err;
        });
}

/**
 * Evaluate incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function evaluateEvent(context, event) {
    console.log('Hello from evaluateEvent: ' + event.message);

    return context.policy().evaluate(event.message)
        .then(function (result) {
            console.log('Policy evaluated: ' + JSON.stringify(result));
            return {
                'result': result
            };
        })
        .catch(function (err) {
            console.log('Got error: ' + err.name + ' : ' + err.message);
            throw err;
        });
}

/**
 * Evaluate incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function evaluateEventForData(context, event) {
    console.log('Hello from evaluateEventForData: ' + event.message);

    var data = {
        'policyInfo': event.hello
    };

    return context.policy().evaluate(event.message, data)
        .then(function (result) {
            console.log('Policy evaluated: ' + JSON.stringify(result));
            return {
                'result': result
            };
        })
        .catch(function (err) {
            console.log('Got error: ' + err.name + ' : ' + err.message);
            throw err;
        });
}