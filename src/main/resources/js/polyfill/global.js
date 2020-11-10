/**
 *  Copyright 2014-2018 Red Hat, Inc.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License")
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
(function (global, vertx) {
  'use strict';

  const ESModuleIOV = Java.type('com.tracelink.dnp.sdk.graal.module.ESModuleIOV');
  const io = new ESModuleIOV(global.vertx);

  global.setTimeout = function (callback, timeout) {
    const args = Array.prototype.slice.call(arguments, 2);

    if (Number(timeout) === 0) {
      // special case
      vertx.runOnContext(function (v) {
        callback.apply(global, args);
      });
    } else {
      return vertx.setTimer(Number(timeout), function (t) {
        callback.apply(global, args);
      });
    }
  };

  global.setInterval = function (callback, timeout) {
    const args = Array.prototype.slice.call(arguments, 2);

    if (Number(timeout) === 0) {
      // special case
      vertx.runOnContext(function (v) {
        callback.apply(global, args);
      });
    } else {
      return vertx.setPeriodic(Number(timeout), function (t) {
        callback.apply(global, args);
      });
    }
  };

  global.setImmediate = function (callback) {
    const args = Array.prototype.slice.call(arguments, 1);

    vertx.runOnContext(function (v) {
      callback.apply(global, args);
    });
  };

  global.clearTimeout = function (id) {
    if (id !== undefined) {
      return vertx.cancelTimer(id);
    }
  };

  global.clearInterval = function (id) {
    if (id !== undefined) {
      return vertx.cancelTimer(id);
    }
  };

  global.clearImmediate = function (id) {
    // NO-OP
  };

  global.global = global

  global.process = {
    env: new Proxy({}, {
      get: function (obj, prop) {
        return io.getenv(prop);
      }
    }),
    engine: 'graaljs',

    nextTick: function (callback) {
      const args = Array.prototype.slice.call(arguments, 1);
      vertx.runOnContext(function () {
        callback.apply(global, args);
      });
    },

    stdout: io.out(),
    stderr: io.err(),
    stdin: io.in(),
    // non standard
    properties: new Proxy({}, {
      set: function (obj, prop, value) {
        if (typeof prop !== 'string') {
          throw new TypeError('Property name must be a String');
        }
        return io.setProperty(prop, value);
      },
      get: function (obj, prop) {
        return io.getProperty(prop);
      }
    })
  };

})(this, vertx);
