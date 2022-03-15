/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testBasicTranslateOperations(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    const k1 = "i18n.solution.incident.welcomeMessage.i18n";
    let k2 = "i18n.solution.incident.farewellMessage.i18n";
    console.log('** Performing Translation: ');
    keys = [k1, k2];
    const translationResult = context.translate().translate(keys);
    console.log('* translationResult * ' + translationResult);
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testMissingLanguageKeyAndMissingDefault(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    const k1 = "i18n.solution.incident.welcomeMessage.i18n";
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("fr", keys);
    console.log('* translationResult * ' + translationResult);
    return {
        [k1]: translationResult[k1],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testMissingLanguageKey(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    const k1 = "i18n.solution.incident.welcomeMessage.i18n";
    const k2 = "i18n.solution.incident.farewellMessage.i18n";
    console.log('** Performing Translation: ');
    keys = [k1, k2];
    const translationResult = context.translate().translate("fr", keys);
    console.log('* translationResult * ' + translationResult);
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testEmptyLanguageKey(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    const k1 = "i18n.solution.incident.welcomeMessage.i18n";
    const k2 = "i18n.solution.incident.farewellMessage.i18n";
    console.log('** Performing Translation: ');
    keys = [k1, k2];
    const translationResult = context.translate().translate("", keys);
    console.log('* translationResult * ' + translationResult);
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testInvalidIETFLanguageKey(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    const k1 = "i18n.solution.incident.welcomeMessage.i18n";
    const k2 = "i18n.solution.incident.farewellMessage.i18n";
    console.log('** Performing Translation: ');
    keys = [k1, k2];
    const translationResult = context.translate().translate("invalid-key", keys);
    console.log('* translationResult * ' + translationResult);
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        result: translationResult
    };
}
/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testPayloadSubstitutionSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.welcomeMessage.i18n";
    let k2 = "i18n.solution.incident.farewellMessage.i18n";
    let payload = new Map();
    payload.set("name", "libsdk");
    payload.set("ID", 1244);

    console.log('** Performing Translation: ');
    keys = [k1, k2];
    const translationResult = context.translate().translate(payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        result: translationResult
    }
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testLocaleAndLanguageKeysOnlyTranslateSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.currency.i18n";
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("English", keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        result: translationResult
    }
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testLocaleAndLanguagePayloadSubstitutionTranslateSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.currency.i18n";
    let unitPrice = 1.63;
    let payload = new Map();
    payload.set("unitPrice", unitPrice);
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("English", "de-DE", payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.currency.i18n";
    let unitPrice = 1.63;
    let payload = new Map();
    payload.set("unitPrice", unitPrice);
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("English", "en-GBB", payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testPayloadSubstitutionTranslateFailure(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.currency.i18n";
    let unitPrice = 1.63;
    let payload = new Map();
    payload.set("unitPrice", unitPrice);
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("English", "en_GB", payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testSolutionIdPayloadSubstitutionTranslateSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.apt.incidentName.i18n";
    let unitPrice = 1.63;
    let payload = new Map();
    payload.set("unitPrice", unitPrice);
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("solution1", "English", "fr_FR", payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        result: translationResult
    };
}

/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testAppNamePayloadSubstitutionTranslateSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.app.apt.incident.currency.i18n";
    let k2 = "i18n.app.mdm.incident.currency.i18n";
    let k3 = "i18n.app.test-app.incident.currency.i18n";
    let unitPrice = 1.63;
    let payload = new Map();
    payload.set("unitPrice", unitPrice);
    console.log('** Performing Translation: ');
    keys = [k1,k2,k3];
    const translationResult = context.translate().translate("solution1", "English", "de-DE", payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        [k3]: translationResult[k3],
        result: translationResult
    };
}
