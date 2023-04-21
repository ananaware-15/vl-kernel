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

function getBoolean(config, key, subKey) {
    var defaultVal = true;
    return {
        'key': config.getBoolean(key, defaultVal),
        'subKey': config.getBoolean(subKey, defaultVal),
        'missing': config.getBoolean('invalidPath', defaultVal)
    };
}

function getObject(config, key, subKey) {
    var defaultVal = { 'name': 'NotFound' };
    var data = {
        'key': config.getObject(key, defaultVal),
        'subKey': config.getObject(subKey, defaultVal),
        'missing': config.getObject('invalidPath', defaultVal)
    };

    console.log('data.key.strValue = ' + data.key.strValue);
    console.log('data.missing.name = ' + data.missing.name);
    return data;
}

function getArray(config, key, subKey) {
    var defaultVal = ['NotFound'];
    var data = {
        'key': config.getArray(key, defaultVal),
        'subKey': config.getArray(subKey, defaultVal),
        'missing': config.getArray('invalidPath', defaultVal),
        'empty': config.getArray('invalidPath')
    };

    console.log('data.key = ' + data.key);
    console.log('data.subKey = ' + data.subKey);
    console.log('data.missing = ' + data.missing);
    console.log('data.empty = ' + data.empty);
    return data;
}

module.export = {
    handleEvent
};
