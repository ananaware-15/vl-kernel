import { WvKey } from '../wv-key';

class BaseOperation {
  constructor (context, event) {
    this.context = context;
    this.event = event;
    this.wvKey = new WvKey();
  }

  async execute () {}
}

module.exports = {
  BaseOperation
};
