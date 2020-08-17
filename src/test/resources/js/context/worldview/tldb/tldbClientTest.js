/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(false);

    const resultFields = new Set();
    resultFields.add('test');
    readContext.setResultFields(resultFields);

    return context.worldview().tldb().getOne(event.message, readContext)
        .then(function (result) {
            console.log('TLDB Result: ' + result);
            return result;
        })
        .catch(function (err) {
            console.log('Got error: ' + err.name + ' : ' + err.message);
            throw err;
        });
}