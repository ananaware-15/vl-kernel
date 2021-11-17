import { TestBrowseOperation } from '../common/js-operations/test-browse-operation';

/**
 * Handle event 'qa-jskerneltest:test-operationsJS:v1'.
 *
 * @param {import('@tracelink/lib-commons').OpusContext} context Opus context
 * @param {*} event   Incoming event
 */
async function handleEvent (context, event) {
  console.log('Running handleEvent: ' + event.message);
  switch (event.message) {
    case 'test-browse-operation': {
      const browse = new TestBrowseOperation(context, event);
      return browse.execute(context, event);
    }
    default:
      context.log().error('Unsupported test case: ' + event.message);
  }
}

module.exports = {
  handleEvent: handleEvent
};
