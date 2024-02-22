/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    var config = context.configuration();
    var key = event.key;
    var subKey = event.subKey;

    switch (event.type) {
        case 'string':
            return getString(config, key, subKey);

        case 'number':
            return getNumber(config, key, subKey);

        case 'boolean':
            return getBoolean(config, key, subKey);

        case 'object':
            return getObject(config, key, subKey);

        case 'array':
            return getArray(config, key, subKey);

        default:
            throw new Error('Invalid event type: ' + event.type);
    }


module.export = {
    handleEvent
};
