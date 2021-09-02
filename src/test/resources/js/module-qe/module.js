/**
 * function called when the module starts.
 *
 * @param {*} context - DNP context
 */
function onStart(context) {
    console.log('***** Starting module1: ' + context);
    console.log('License Plate = ' + context.headers().event().licensePlate());
    console.log('Transport Instance = ' + context.transport());
    context.instanceCache().createCache().put('onHealthCheck', 0);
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
    var cache = context.instanceCache().getCache();
    var count = cache.get('onHealthCheck') + 1;
    console.debug('***** Performing health check, count = ' + count);
    cache.put('onHealthCheck', count);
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