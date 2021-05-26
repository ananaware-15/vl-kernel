/**
 * function called when the module starts.
 *
 * @param {*} context - DNP context
 */
function onStart(context) {
    console.log('***** Starting module1: ' + context);
    console.log('License Plate = ' + context.headers().event().licensePlate());
    console.log('Transport Instance = ' + context.transport());
}

/**
 * function called when the module is notified of a configuration change.
 *
 * @param {*} context - DNP context
 */
function onConfigChange(context) {
    console.log('***** New config for module1 key1=' + context.configuration().getString('key1'));
}

/**
 * function called to perform a health check.
 *
 * @param {*} context - DNP context
 */
function onHealthCheck(context) {
    console.log('***** Performing health check, Solution Instance = ' + context.solution());
}

/**
 * function called when the module stops.
 *
 * @param {*} context - DNP context
 */
function onFinish(context) {
    console.log('***** Stopping module1: ' + context);
    console.log('License Plate = ' + context.headers().event().licensePlate());
}