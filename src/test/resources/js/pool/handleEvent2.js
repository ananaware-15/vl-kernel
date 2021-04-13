import { DateUtils } from './DateUtils'

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    const now = new DateUtils().nowAsUTCString();
    return {
        'now': now,
        'message': 'handleEvent-2'
    };
}
