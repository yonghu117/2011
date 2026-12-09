// Builda SDK Unity WebGL bridge (C# <-> window.Builda.*).
// Generic invoker: 4 exports dispatch by dot path instead of exporting per API -- adding a request-style API only changes Builda.cs on the C# side;
// this file stays stable; subscription events (Builda.events.*) have 3 separate exports (BuildaEventsInit/On/Off),
// and adding events likewise only changes the C# side. Results always cross the bridge as JSON strings, shaped like BuildaResult in builda-sdk.d.ts.
// Async callbacks trigger C# [MonoPInvokeCallback] static functions via makeDynCall (dispatched by requestId,
// mirroring sdk_result in agent/sdk/godot/builda.gd).
var BuildaBridgeLib = {
  $BuildaBridge: {
    callback: null,
    eventCallback: null,
    eventSubs: {},

    resolve: function (path) {
      var target = window.Builda;
      var parts = path.split(".");
      for (var i = 0; i < parts.length - 1; i++) {
        target = target ? target[parts[i]] : undefined;
      }
      return { parent: target, leaf: parts[parts.length - 1] };
    },

    fail: function (message) {
      return JSON.stringify({ ok: false, error: { code: "JS_ERROR", message: String(message) } });
    },

    // Return values not shaped like BuildaResult (sync properties/utility functions) are wrapped as {ok:true,data:v},
    // matching builda.gd's wrapping convention for safeArea/assets.url.
    wrap: function (value) {
      if (value && typeof value === "object" && typeof value.ok === "boolean") {
        return JSON.stringify(value);
      }
      return JSON.stringify({ ok: true, data: value === undefined ? null : value });
    },

    toHeap: function (str) {
      var len = lengthBytesUTF8(str) + 1;
      var ptr = _malloc(len);
      stringToUTF8(str, ptr, len);
      return ptr;
    },

    deliver: function (requestId, json) {
      if (!BuildaBridge.callback) {
        return;
      }
      var ptr = BuildaBridge.toHeap(json);
      {{{ makeDynCall('vii', 'BuildaBridge.callback') }}}(requestId, ptr);
      _free(ptr);
    },

    // Subscription events (Builda.events.*) -> C# [MonoPInvokeCallback] (namePtr, payloadJsonPtr);
    // pointers are freed as soon as the callback returns; the C# side must copy inside the callback.
    deliverEvent: function (name, json) {
      if (!BuildaBridge.eventCallback) {
        return;
      }
      var namePtr = BuildaBridge.toHeap(name);
      var jsonPtr = BuildaBridge.toHeap(json);
      {{{ makeDynCall('vii', 'BuildaBridge.eventCallback') }}}(namePtr, jsonPtr);
      _free(jsonPtr);
      _free(namePtr);
    }
  },

  BuildaInit: function (cb) {
    BuildaBridge.callback = cb;
  },

  BuildaEventsInit: function (cb) {
    BuildaBridge.eventCallback = cb;
  },

  // Subscribe once to window.Builda.events by event name (idempotent per name); returns 1 on success, 0 means the SDK is not loaded or has no events
  // (old SDK); the C# side may retry later.
  BuildaEventsOn: function (namePtr) {
    var name = UTF8ToString(namePtr);
    if (!window.Builda || !window.Builda.events || typeof window.Builda.events.on !== "function") {
      return 0;
    }
    if (BuildaBridge.eventSubs[name]) {
      return 1;
    }
    var handler = function (payload) {
      BuildaBridge.deliverEvent(name, JSON.stringify(payload === undefined ? null : payload));
    };
    BuildaBridge.eventSubs[name] = handler;
    window.Builda.events.on(name, handler);
    return 1;
  },

  BuildaEventsOff: function (namePtr) {
    var name = UTF8ToString(namePtr);
    var handler = BuildaBridge.eventSubs[name];
    if (!handler) {
      return;
    }
    delete BuildaBridge.eventSubs[name];
    if (window.Builda && window.Builda.events && typeof window.Builda.events.off === "function") {
      window.Builda.events.off(name, handler);
    }
  },

  // Async call: path such as "privateKV.get"; argsJson is a JSON array (spread into individual arguments);
  // the Promise result calls back (requestId, jsonPtr); jsonPtr is freed as soon as the callback returns; the C# side must copy inside the callback.
  BuildaCall: function (pathPtr, argsPtr, requestId) {
    var path = UTF8ToString(pathPtr);
    try {
      if (!window.Builda) {
        throw new Error("Builda SDK not loaded (builda-sdk.js missing)");
      }
      var argsJson = UTF8ToString(argsPtr);
      var args = argsJson ? JSON.parse(argsJson) : [];
      var r = BuildaBridge.resolve(path);
      if (!r.parent || typeof r.parent[r.leaf] !== "function") {
        throw new Error("Unknown Builda API: " + path);
      }
      Promise.resolve(r.parent[r.leaf].apply(r.parent, args)).then(function (res) {
        BuildaBridge.deliver(requestId, BuildaBridge.wrap(res));
      }).catch(function (e) {
        BuildaBridge.deliver(requestId, BuildaBridge.fail(e));
      });
    } catch (e) {
      BuildaBridge.deliver(requestId, BuildaBridge.fail(e));
    }
  },

  // Sync call: invokes functions, reads properties (runtime.gameId / assets.baseUrl / mic.read, etc.).
  // Returns a UTF-8 pointer on the heap; the C# side must call BuildaFree to release it after reading.
  BuildaCallSync: function (pathPtr, argsPtr) {
    var out;
    try {
      if (!window.Builda) {
        throw new Error("Builda SDK not loaded (builda-sdk.js missing)");
      }
      var path = UTF8ToString(pathPtr);
      var argsJson = UTF8ToString(argsPtr);
      var args = argsJson ? JSON.parse(argsJson) : [];
      var r = BuildaBridge.resolve(path);
      if (!r.parent || !(r.leaf in r.parent)) {
        throw new Error("Unknown Builda API: " + path);
      }
      var v = typeof r.parent[r.leaf] === "function" ? r.parent[r.leaf].apply(r.parent, args) : r.parent[r.leaf];
      out = BuildaBridge.wrap(v);
    } catch (e) {
      out = BuildaBridge.fail(e);
    }
    return BuildaBridge.toHeap(out);
  },

  BuildaFree: function (ptr) {
    _free(ptr);
  }
};

autoAddDeps(BuildaBridgeLib, "$BuildaBridge");
mergeInto(LibraryManager.library, BuildaBridgeLib);
