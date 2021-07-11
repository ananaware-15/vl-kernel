/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function testBasicTranslateOperations(context, event) {
    console.log('** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('** Hello from handleEvent: ' + event.message);
    let k1 = "i8n.apt.hello.i8n";
    let k2 = "i8n.apt.bye.i8n";
    console.log('** Performing Translation: ');
    let translationResult = context.translate([k1, k2]);
    console.log('** Performing Translation: ' + translationResult);
    return {
        'k1': translationResult.get(k1),
        'k2': translationResult.get(k2),
        'endingSize': translationResult.size
    };
}

