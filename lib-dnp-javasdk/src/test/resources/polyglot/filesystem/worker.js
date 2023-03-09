import { JSONPath } from 'jsonpath-plus';

class Worker {

  constructor (input) {
    const obj = {
      id: input
    };
    this.id = JSONPath({path: '$.id', json: obj, flatten: true}).toString();
  }

  getId () {
    return this.id;
  }

  beginWork () {
    this.date = new Date();
  }

  endWork () {
    const dateString = this.date.toUTCString();
    return `Work [${this.id}] started [${dateString}]`
  }
}

module.exports = {
  Worker
};
