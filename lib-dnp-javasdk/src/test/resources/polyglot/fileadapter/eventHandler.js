import { Worker } from './worker';

function preRegister () {
}

function handleEvent (id) {
  const worker = new Worker(id);
  worker.beginWork();

  const result = worker.endWork();
  return {
    id: worker.getId(),
    message: `Worker result: ${result}`
  };
}

module.exports = {
    preRegister,
    handleEvent: handleEvent
};
