import { Worker } from './worker';

function main (id) {
  const worker = new Worker(id);
  worker.beginWork();

  const result = worker.endWork();
  return {
    id: worker.getId(),
    message: `Worker result: ${result}`
  };
}

function foo() {
    return 'Hi';
}

module.exports = {
    main,
    foo
};
