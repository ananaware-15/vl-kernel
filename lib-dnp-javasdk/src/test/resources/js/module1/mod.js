/**
 * function called when the module starts.
 *
 * @param {*} context - DNP context
 */
function onStart(context) {
    console.log('***** Starting module1: ');
    console.log('Transport Instance = ' + context.transport());
}

/**
 * function called when the module stops.
 *
 * @param {*} context - DNP context
 */
function onFinish(context) {
    console.log('***** Stopping module1: ');
    console.log('License Plate = ' + context.headers().event().licensePlate());
}

/**
 * function called when the module config changes.
 *
 * @param {*} context - DNP context
 */
function onConfigChange(context) {
    console.log('***** module1 onConfigChange: ');
    console.log('License Plate = ' + context.headers().event().licensePlate());
}

/**
 * function called when the module health is checked.
 *
 * @param {*} context - DNP context
 */
function onHealthCheck(context) {
    console.log('***** module1 onHealthCheck: ');
    console.log('License Plate = ' + context.headers().event().licensePlate());
}
