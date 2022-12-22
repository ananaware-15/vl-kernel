/**
 * Setup overrides for setTimeout, setInterval, and setImmediate using the supplied timer client
 */
(function (global, timer) {
  'use strict';

  global.setTimeout = function (callback, timeout) {
    return timer.timer(timeout, callback);
  };

  global.setInterval = function (callback, timeout) {
    return timer.schedulePeriodicTask(timeout, callback);
  };

  global.setImmediate = function (callback) {
    return timer.timer(0, callback);
  };

  global.clearTimeout = function (id) {
    if (id !== undefined) {
      return timer.cancelTimer(id);
    } else {
      return false;
    }
  };

  global.clearInterval = function (id) {
    if (id !== undefined) {
      return timer.cancelTimer(id);
    } else {
      return false;
    }
  };

  global.clearImmediate = function (id) {
    // NO-OP
  };

})(this, timer);
