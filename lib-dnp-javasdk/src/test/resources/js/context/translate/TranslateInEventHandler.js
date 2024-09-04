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
    context.log().trace('* translationResult=' + JSON.stringify([...translationResult]));
    translationResult.forEach((translation, resourceKey) => context.log().trace(`**** ${resourceKey} => ${translation}`));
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
function testPayloadSubstitutionNull(context, event) {
    const k1 = "i18n.solution.incident.welcomeMessage.i18n";
    let k2 = "i18n.solution.incident.farewellMessage.i18n";
    keys = [k1, k2];
    const translationResult = context.translate().translate("solutionId", null, null, null, keys);
    context.log().trace('* translationResult=' + JSON.stringify([...translationResult]));
    translationResult.forEach((translation, resourceKey) => context.log().trace(`**** ${resourceKey} => ${translation}`));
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
function testLocaleAndLanguageKeysOnlyTranslateSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.currency.i18n";
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("de", keys);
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
function testConditionalMessageHubTemplate(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.template.xtt-link-actions.INBOUND_FAILURE.body.i18n";
    console.log('** Performing Translation: ');
    keys = [k1];
    const gqlOutput = '{\"id\":\"transactions/date=20240826/transactionType=ARTEMIS_B2B_SAMPLE/2fe15577-0498-4fa9-a6c5-a4ca8c6a9a35/xttLinkActionsB2bMessage.json\",\"objectType\":\"xtt-link-actions:xttLinkActionsB2bMessage\",\"subType\":null,\"xttLinkActionsB2bMessageExchangedByB2bConnection\":[{\"to\":{\"data\":{\"connectionName\":\"KENCO_LA_TEST1\",\"choreographyType\":\"OTHER\",\"connectionType\":null}}}],\"xttLinkActionsB2bMessageRecipientNetworkNode\":[],\"xttLinkActionsb2bMessageSenderNetworkNode\":[{\"to\":{\"data\":{\"name\":\"KenCo\"}}}],\"xttLinkActionsB2bMessageRelatesToB2bTransactionTypeMaster\":[{\"to\":{\"data\":{\"b2bTransactionTypeName\":\"ARTEMIS_B2B_SAMPLE\",\"displayName\":null}}}],\"xttLinkActionsB2bMessageReceivedByApplication\":[],\"xttLinkActionsB2bMessageSentByApplication\":[{\"to\":{\"data\":{\"applicationDisplayName\":\"Extensible Tracelink Transfer Link Actions\"}}}],\"data\":{\"b2bTransactionStartTimestamp\":1724698974398,\"direction\":\"INBOUND\",\"customerFormatFileName\":\"KenCo inbound ARTEMIS_B2B_SAMPLE\",\"customerFormatFileSize\":43,\"b2bTransactionInformation\":{\"b2bTransactionResponse\":{\"b2bResultCode\":\"FAILURE\",\"errorResponse\":{\"errorMessageText\":\"Could not get transformVersion for networkNodeId ffae05b7-6605-491d-b593-8e0295b4f8ec, b2bConnectionId 173c60f8-8606-496d-859e-e3c3efee4db9, b2bTransactionTypeMasterId 62eab326-7492-4d5d-947e-ecf6f696e0a1, and direction INBOUND.\"}}}}}';
    const documentPayloadObj = JSON.parse(gqlOutput);
    const translationResult = context.translate().translate('1111', 'en-US', '', documentPayloadObj, keys);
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
    const translationResult = context.translate().translate("fr", "de-DE", payload, keys);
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
function testConditionalHelperTranslateSuccess(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i18n.solution.incident.currency.i18n";
    let k2 = "i18n.solution.incident.currency1.i18n";
    let payload = new Map();
    let numberOfDays = 24;
    payload.set("aptBusinessObjectId", "aptBusinessObjectId");
    payload.set("numberOfDays", numberOfDays);
    payload.set("aptBusinessObjectId", "aptBusinessObjectId");
    payload.set("processSummary", "Minor Incident");
    let payload2 = new Map();
    numberOfDays = 1;
    payload2.set("aptBusinessObjectId", "aptBusinessObjectId");
    payload2.set("numberOfDays", numberOfDays);
    payload2.set("aptBusinessObjectId", "aptBusinessObjectId");
    payload2.set("processSummary", "Minor Incident");
    console.log('** Performing Translation: ');
    keys = [k1];
    const translationResult = context.translate().translate("fr", "de-DE", payload, keys);
    const translationResult2 = context.translate().translate("fr", "de-DE", payload2, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult2[k1],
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
    const translationResult = context.translate().translate("fr", "en-GBB", payload, keys);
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
    const translationResult = context.translate().translate("fr", "en_GB", payload, keys);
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
    const translationResult = context.translate().translate("solution1", "fr", "fr_FR", payload, keys);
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
    const translationResult = context.translate().translate("solution1", "fr", "de-DE", payload, keys);
    console.log('* translationResult * ' + translationResult)
    return {
        [k1]: translationResult[k1],
        [k2]: translationResult[k2],
        [k3]: translationResult[k3],
        result: translationResult
    };
}
