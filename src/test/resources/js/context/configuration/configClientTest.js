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

        case 'object':
            return getObject(config, key, subKey);

        default:
            throw new Error('Invalid event type: ' + event.type);
    }
}

function getString(config, key, subKey) {
    var defaultVal = 'defaultString';
    return {
        'key': config.getString(key, defaultVal),
        'subKey': config.getString(subKey, defaultVal),
        'missing': config.getString('invalidPath', defaultVal)
    };
}

function getNumber(config, key, subKey) {
    var defaultVal = 12345;
    return {
        'key': config.getNumber(key, defaultVal),
        'subKey': config.getNumber(subKey, defaultVal),
        'missing': config.getNumber('invalidPath', defaultVal)
    };
}

function getObject(config, key, subKey) {
    var defaultVal = { 'name': 'NotFound' };
    return {
        'key': config.getObject(key, defaultVal),
        'subKey': config.getObject(subKey, defaultVal),
        'missing': config.getObject('invalidPath', defaultVal)
    };
}
