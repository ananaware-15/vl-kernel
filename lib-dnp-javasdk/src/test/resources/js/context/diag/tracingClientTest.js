/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    console.log('***** Hello from handleEvent: ' + event.operationName);
    const tags = {
        'operation': event.operationName,
        'isError': event.isError
    };
    const traceOperation = context.diag().trace().initiateSpan(event.operationName, tags)
    console.log('*** Started tracing: ' + event.operationName);

    const error = event.isError ? new Error('There was an error during span') : undefined;
    context.diag().trace().endSpan(traceOperation, error);
    console.log('*** Finished tracing: ' + event.operationName);

    return tags;
}
