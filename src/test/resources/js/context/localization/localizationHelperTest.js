/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    const includeDefault = event.includeDefault;
    const language = context.headers().event().localizationCode();

    var helper;
    if (event.includeDefault) {
        helper = context.localizationHelper({
                    en: './i18n/en.json',
                    de: './i18n/de.json',
                    es: './no/such/file.json',
                    it: './i18n/invalid.json',
                    default: './i18n/en.json'});
    } else {
        helper = context.localizationHelper({
                    en: './i18n/en.json',
                    de: './i18n/de.json'});
    }

    return helper.load(language)
        .then(function (l) {
            return helper.localize('i18n.browse.action.edit.i18n');
        })
        .catch(function (ex) {
            console.log('Error: ' + ex.message);
            throw ex;
        });
}
