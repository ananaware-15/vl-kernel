/**
 * function called when the module starts.
 *
 * @param {*} context - DNP context
 */
function onStart(context) {
    console.log('***** Starting module1: ');
    console.log('License Plate = ' + context.headers().event().licensePlate());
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