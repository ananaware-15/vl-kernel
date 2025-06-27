/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    switch (event.test) {
        case 'initialize':
            return initialize(context, event);
        case 'check':
            return check(context, event);
        default:
            throw new Error('Invalid test case: ' + event.test);
    }
}

async function initialize(context, event) {
    const PolyglotFeatureFlagClientProvider = Java.type('com.tracelink.dnp.sdk.featureflags.PolyglotFeatureFlagClientProvider');
    try {
        await PolyglotFeatureFlagClientProvider.initialize(context);
        return {
            success: true
        };
    } catch (err) {
        return {
            success: false,
            name: err.name,
            message: err.message
        };
    }
}

function check(context, event) {
    const PolyglotFeatureFlagClientProvider = Java.type('com.tracelink.dnp.sdk.featureflags.PolyglotFeatureFlagClientProvider');
    try {
        const result = PolyglotFeatureFlagClientProvider.check(event.key, event.defaultValue, context);
        return {
            success: true,
            result: result
        };
    } catch (err) {
        return {
            success: false,
            name: err.name,
            message: err.message
        };
    }
}
