// Emscripten only emits members inside mergeInto; the bridge implementation must be declared as a library object with a $ prefix,
// and every exported function must depend on it explicitly via __deps, otherwise the implementation is dropped entirely and is undefined at runtime.
mergeInto(LibraryManager.library, {
  $CysjOnlineBridge__deps: ['malloc', 'free'],
  $CysjOnlineBridge: {
    callback: null,
    gateways: {},
    rooms: {},
    websocketRooms: {},
    chatMessageOffs: {},
    channelIds: { control_reliable: 1, game_reliable: 2, state_unreliable: 3 },

    /** Copies the event type and JSON payload to the wasm heap and calls back into C#. */
    emit: function (handle, type, payload) {
      if (!CysjOnlineBridge.callback) return;
      var text = typeof payload === "string" ? payload : JSON.stringify(payload || {});
      var typeBytes = lengthBytesUTF8(type) + 1;
      var payloadBytes = lengthBytesUTF8(text) + 1;
      var typePtr = _malloc(typeBytes);
      var payloadPtr = _malloc(payloadBytes);
      stringToUTF8(type, typePtr, typeBytes);
      stringToUTF8(text, payloadPtr, payloadBytes);
      try {
        CysjOnlineBridge.invokeCallback(handle, typePtr, payloadPtr);
      } finally {
        _free(typePtr);
        _free(payloadPtr);
      }
    },

    /** Calls a function pointer in a way compatible with different Emscripten versions. */
    invokeCallback: function (handle, typePtr, payloadPtr) {
      if (typeof Runtime !== "undefined" && Runtime.dynCall) {
        Runtime.dynCall("viii", CysjOnlineBridge.callback, [handle, typePtr, payloadPtr]);
      } else if (typeof dynCall_viii === "function") {
        dynCall_viii(CysjOnlineBridge.callback, handle, typePtr, payloadPtr);
      } else if (typeof dynCall === "function") {
        dynCall("viii", CysjOnlineBridge.callback, [handle, typePtr, payloadPtr]);
      } else {
        wasmTable.get(CysjOnlineBridge.callback)(handle, typePtr, payloadPtr);
      }
    },

    /** Apply a host-injected test slot Gateway override only when both configured and override URLs match the test allowlist. */
    resolveGatewayUrl: function (configuredUrl) {
      if (typeof configuredUrl !== "string") return configuredUrl;
      // Keep the RegExp inside the function body: Emscripten's stringifyWithFunctions serializes
      // RegExp properties on library objects as `{}` instead of a RegExp literal.
      var pattern = /^wss:\/\/builda-test-online(?:[2-9]|[1-9][0-9])?\.poni\.fun(\/.*)?$/;
      var trimmed = configuredUrl.trim();
      if (!pattern.test(trimmed)) return configuredUrl;
      var host = typeof window !== "undefined" ? window.__cysjHost : null;
      var sm = host && host.sharedMemory;
      var rawOverride = sm && typeof sm._buildaOnlineGatewayOverride === "string" ? sm._buildaOnlineGatewayOverride.trim() : "";
      if (!rawOverride || !pattern.test(rawOverride)) return configuredUrl;
      return rawOverride;
    },

    gatewayConnect: function (handle, url) {
      CysjOnlineBridge.gatewayClose(handle, "replace");
      try {
        var effectiveUrl = CysjOnlineBridge.resolveGatewayUrl(url);
        var socket = new WebSocket(effectiveUrl);
        CysjOnlineBridge.gateways[handle] = socket;
        socket.onopen = function () {
          if (CysjOnlineBridge.gateways[handle] !== socket) return;
          CysjOnlineBridge.emit(handle, "gateway_open", {});
        };
        socket.onmessage = function (event) {
          if (CysjOnlineBridge.gateways[handle] !== socket) return;
          CysjOnlineBridge.emit(handle, "gateway_message", String(event.data || ""));
        };
        socket.onerror = function (event) {
          if (CysjOnlineBridge.gateways[handle] !== socket) return;
          CysjOnlineBridge.emit(handle, "gateway_error", { message: event && event.message ? event.message : "websocket_error" });
        };
        // Only a socket that is still registered may report a close; a replaced old connection must not terminate the new one.
        socket.onclose = function (event) {
          if (CysjOnlineBridge.gateways[handle] !== socket) return;
          delete CysjOnlineBridge.gateways[handle];
          CysjOnlineBridge.emit(handle, "gateway_closed", { code: event.code || 1006, reason: event.reason || "" });
        };
      } catch (error) {
        CysjOnlineBridge.emit(handle, "gateway_error", { message: error && error.message ? error.message : String(error) });
      }
    },

    gatewaySend: function (handle, text) {
      var socket = CysjOnlineBridge.gateways[handle];
      if (!socket || socket.readyState !== WebSocket.OPEN) {
        CysjOnlineBridge.emit(handle, "gateway_error", { message: "gateway_closed" });
        return;
      }
      socket.send(text);
    },

    gatewayClose: function (handle, reason) {
      var socket = CysjOnlineBridge.gateways[handle];
      if (!socket) return;
      delete CysjOnlineBridge.gateways[handle];
      try {
        socket.close(1000, reason || "client_close");
      } catch (_error) {
        try { socket.close(); } catch (_ignored) {}
      }
    },

    roomConnect: function (handle, iceServersJson, relayOnly) {
      CysjOnlineBridge.roomClose(handle, "replace");
      try {
        var iceServers = JSON.parse(iceServersJson || "[]");
        var peer = new RTCPeerConnection({
          iceServers: iceServers,
          iceTransportPolicy: relayOnly ? "relay" : "all"
        });
        var room = {
          peer: peer,
          channels: {},
          candidates: []
        };
        CysjOnlineBridge.rooms[handle] = room;
        peer.onicecandidate = function (event) {
          if (event.candidate) room.candidates.push(event.candidate.toJSON());
        };
        // disconnected is a self-healing transient state; consistent with H5/Godot/Unity native, only failed/closed are treated as terminal.
        peer.onconnectionstatechange = function () {
          var state = peer.connectionState || "unknown";
          CysjOnlineBridge.emit(handle, "room_state", { connection_state: state });
          if (state === "failed" || state === "closed") {
            CysjOnlineBridge.emit(handle, "room_closed", { reason: "webrtc_" + state });
          }
        };
        CysjOnlineBridge.createChannel(handle, "control_reliable", true);
        CysjOnlineBridge.createChannel(handle, "game_reliable", true);
        CysjOnlineBridge.createChannel(handle, "state_unreliable", false);
        peer.createOffer()
          .then(function (offer) { return peer.setLocalDescription(offer); })
          .then(function () { return CysjOnlineBridge.waitIceComplete(peer); })
          .then(function () {
            var sdp = peer.localDescription && peer.localDescription.sdp ? peer.localDescription.sdp : "";
            var hasCandidate = room.candidates.length > 0 || sdp.split(/\r?\n/).some(function (line) {
              return line.indexOf("a=candidate:") === 0;
            });
            if (!hasCandidate) throw new Error("ICE gathering timed out without a usable candidate");
            CysjOnlineBridge.emit(handle, "room_offer", { sdp: sdp, candidates: room.candidates });
          })
          .catch(function (error) {
            CysjOnlineBridge.emit(handle, "room_error", { message: error && error.message ? error.message : String(error) });
          });
      } catch (error) {
        CysjOnlineBridge.emit(handle, "room_error", { message: error && error.message ? error.message : String(error) });
      }
    },

    createChannel: function (handle, name, ordered) {
      var room = CysjOnlineBridge.rooms[handle];
      var options = { negotiated: true, id: CysjOnlineBridge.channelIds[name], ordered: ordered };
      if (!ordered) options.maxRetransmits = 0;
      var channel = room.peer.createDataChannel(name, options);
      channel.binaryType = "arraybuffer";
      room.channels[name] = channel;
      channel.onopen = function () {
        CysjOnlineBridge.emit(handle, "room_channel", { channel: name, state: "open" });
        CysjOnlineBridge.checkRoomOpen(handle);
      };
      channel.onclose = function () {
        CysjOnlineBridge.emit(handle, "room_channel", { channel: name, state: "closed" });
      };
      channel.onerror = function (event) {
        CysjOnlineBridge.emit(handle, "room_error", { message: event && event.message ? event.message : "datachannel_error" });
      };
      channel.onmessage = function (event) {
        try {
          if (!(event.data instanceof ArrayBuffer)) throw new Error("binary frame required");
          var bytes = new Uint8Array(event.data);
          var binary = "";
          for (var index = 0; index < bytes.length; index += 0x8000) {
            binary += String.fromCharCode.apply(null, bytes.subarray(index, index + 0x8000));
          }
          CysjOnlineBridge.emit(handle, "room_message", { channel: name, frame_base64: btoa(binary) });
        } catch (_error) {
          CysjOnlineBridge.emit(handle, "room_error", { message: "invalid_room_binary_frame" });
        }
      };
    },

    checkRoomOpen: function (handle) {
      var room = CysjOnlineBridge.rooms[handle];
      if (!room) return;
      var channels = room.channels;
      if (channels.control_reliable && channels.game_reliable && channels.state_unreliable &&
          channels.control_reliable.readyState === "open" &&
          channels.game_reliable.readyState === "open" &&
          channels.state_unreliable.readyState === "open") {
        CysjOnlineBridge.emit(handle, "room_open", {});
      }
    },

    roomSetRemoteAnswer: function (handle, answerSdp) {
      var room = CysjOnlineBridge.rooms[handle];
      if (!room) return;
      room.peer.setRemoteDescription({ type: "answer", sdp: answerSdp }).catch(function (error) {
        CysjOnlineBridge.emit(handle, "room_error", { message: error && error.message ? error.message : String(error) });
      });
    },

    roomSend: function (handle, channelName, frameBase64) {
      var room = CysjOnlineBridge.rooms[handle];
      var channel = room && room.channels[channelName];
      if (!channel || channel.readyState !== "open") {
        CysjOnlineBridge.emit(handle, "room_error", { message: "room_channel_closed" });
        return;
      }
      var binary = atob(frameBase64 || "");
      var bytes = new Uint8Array(binary.length);
      for (var index = 0; index < binary.length; index++) bytes[index] = binary.charCodeAt(index);
      channel.send(bytes.buffer);
    },

    roomClose: function (handle, reason) {
      var room = CysjOnlineBridge.rooms[handle];
      if (!room) return;
      delete CysjOnlineBridge.rooms[handle];
      Object.keys(room.channels).forEach(function (name) {
        try { room.channels[name].close(); } catch (_error) {}
      });
      try { room.peer.close(); } catch (_ignored) {}
      CysjOnlineBridge.emit(handle, "room_closed", { reason: reason || "client_close" });
    },

    roomWebSocketConnect: function (handle, url, authJson) {
      CysjOnlineBridge.roomWebSocketClose(handle, "replace");
      try {
        var auth = JSON.parse(authJson || "{}");
        var socket = new WebSocket(url);
        socket.binaryType = "arraybuffer";
        CysjOnlineBridge.websocketRooms[handle] = socket;
        socket.onopen = function () {
          if (CysjOnlineBridge.websocketRooms[handle] !== socket) return;
          socket.send(JSON.stringify({
            type: "room_connect",
            room_id: auth.room_id || "",
            token: auth.token || "",
            transport_epoch: Number(auth.transport_epoch || 0),
            resume: auth.resume === true
          }));
          CysjOnlineBridge.emit(handle, "room_websocket_open", {});
        };
        socket.onmessage = function (event) {
          if (CysjOnlineBridge.websocketRooms[handle] !== socket) return;
          try {
            if (!(event.data instanceof ArrayBuffer)) throw new Error("binary frame required");
            var bytes = new Uint8Array(event.data);
            if (bytes.length < 2) throw new Error("short frame");
            var channel = "";
            Object.keys(CysjOnlineBridge.channelIds).some(function (name) {
              if (CysjOnlineBridge.channelIds[name] !== bytes[0]) return false;
              channel = name;
              return true;
            });
            if (!channel) throw new Error("invalid channel");
            var binary = "";
            var frame = bytes.subarray(1);
            for (var index = 0; index < frame.length; index += 0x8000) {
              binary += String.fromCharCode.apply(null, frame.subarray(index, index + 0x8000));
            }
            CysjOnlineBridge.emit(handle, "room_message", { channel: channel, frame_base64: btoa(binary) });
          } catch (_error) {
            CysjOnlineBridge.emit(handle, "room_websocket_error", { message: "invalid_room_binary_frame" });
          }
        };
        socket.onerror = function () {
          if (CysjOnlineBridge.websocketRooms[handle] !== socket) return;
          CysjOnlineBridge.emit(handle, "room_websocket_error", { message: "websocket_error" });
        };
        socket.onclose = function (event) {
          if (CysjOnlineBridge.websocketRooms[handle] !== socket) return;
          delete CysjOnlineBridge.websocketRooms[handle];
          CysjOnlineBridge.emit(handle, "room_websocket_closed", {
            code: event.code || 1006,
            reason: event.reason || "websocket_closed"
          });
        };
      } catch (error) {
        CysjOnlineBridge.emit(handle, "room_websocket_error", {
          message: error && error.message ? error.message : "websocket_connect_failed"
        });
      }
    },

    roomWebSocketSend: function (handle, channelName, frameBase64) {
      var socket = CysjOnlineBridge.websocketRooms[handle];
      if (!socket || socket.readyState !== WebSocket.OPEN) {
        CysjOnlineBridge.emit(handle, "room_websocket_error", { message: "websocket_closed" });
        return;
      }
      if (channelName === "state_unreliable" && socket.bufferedAmount > 262144) return;
      if (socket.bufferedAmount > 1048576) {
        CysjOnlineBridge.roomWebSocketClose(handle, "websocket_backlog_exceeded");
        return;
      }
      var binary = atob(frameBase64 || "");
      var message = new Uint8Array(binary.length + 1);
      message[0] = CysjOnlineBridge.channelIds[channelName] || 0;
      for (var index = 0; index < binary.length; index++) message[index + 1] = binary.charCodeAt(index);
      socket.send(message.buffer);
    },

    roomWebSocketClose: function (handle, reason) {
      var socket = CysjOnlineBridge.websocketRooms[handle];
      if (!socket) return;
      delete CysjOnlineBridge.websocketRooms[handle];
      try { socket.close(1000, reason || "client_close"); }
      catch (_error) { try { socket.close(); } catch (_ignored) {} }
    },

    waitIceComplete: function (peer) {
      if (peer.iceGatheringState === "complete") return Promise.resolve();
      return new Promise(function (resolve) {
        var done = false;
        var finish = function () {
          if (done) return;
          done = true;
          peer.removeEventListener("icegatheringstatechange", onState);
          resolve();
        };
        var onState = function () {
          if (peer.iceGatheringState === "complete") finish();
        };
        peer.addEventListener("icegatheringstatechange", onState);
        setTimeout(finish, 10000);
      });
    },

    /** Internal chat group interface the Builda SDK reserves for the Online SDK; returns null when an older host lacks it, and is re-probed every time. */
    hostOnline: function () {
      var online = window.Builda && window.Builda.__online;
      if (!online || typeof online.joinChatGroup !== "function" || typeof online.quitChatGroup !== "function") return null;
      return online;
    },

    chatGroupAvailable: function () {
      return CysjOnlineBridge.hostOnline() ? 1 : 0;
    },

    /** Host Room enter/leave notification interface; probed separately from chat groups, since an older host may have only one of the two. */
    hostRoomOnline: function () {
      var online = window.Builda && window.Builda.__online;
      if (!online || typeof online.enterRoom !== "function" || typeof online.leaveRoom !== "function") return null;
      return online;
    },

    hostRoomAvailable: function () {
      return CysjOnlineBridge.hostRoomOnline() ? 1 : 0;
    },

    hostRoomInviteAvailable: function () {
      var online = window.Builda && window.Builda.__online;
      return online && typeof online.takeInviteInfo === "function" ? 1 : 0;
    },

    /** Reads the launch invitation once, makes a best effort to fill in the inviter profile with Builda.getRoleInfo, and relays the result to C#. */
    hostRoomInviteTake: function (handle, requestId, timeoutMs) {
      var finish = function (ok, code, message, invite) {
        CysjOnlineBridge.emit(handle, "room_invite_result", {
          request_id: requestId,
          ok: ok,
          error_code: code || "",
          message: message || "",
          invite: invite ? {
            room_id: invite.roomId,
            inviter_id: invite.inviter.id,
            inviter_name: invite.inviter.name,
            inviter_avatar: invite.inviter.avatar
          } : null
        });
      };
      var online = window.Builda && window.Builda.__online;
      if (!online || typeof online.takeInviteInfo !== "function") {
        finish(false, "ROOM_INVITE_UNAVAILABLE", "Builda host does not provide room invites", null);
        return;
      }
      var normalize = function (value) {
        value = value || {};
        var inviter = value.inviter || {};
        var roomId = typeof value.roomId === "string" ? value.roomId : "";
        var inviterId = inviter.id == null ? "" : String(inviter.id);
        if (!roomId || !inviterId) return null;
        return {
          roomId: roomId,
          inviter: {
            id: inviterId,
            name: typeof inviter.name === "string" ? inviter.name : "",
            avatar: typeof inviter.avatar === "string" ? inviter.avatar : ""
          }
        };
      };
      var fill = function (invite) {
        if (!invite || (invite.inviter.name && invite.inviter.avatar) || typeof window.Builda.getRoleInfo !== "function") return Promise.resolve(invite);
        return Promise.resolve(window.Builda.getRoleInfo([invite.inviter.id], { timeoutMs: timeoutMs })).then(function (profile) {
          var info = profile && profile.ok === true && profile.data && profile.data[invite.inviter.id];
          if (info) {
            if (!invite.inviter.name && typeof info.userName === "string") invite.inviter.name = info.userName;
            if (!invite.inviter.avatar && typeof info.userImg === "string") invite.inviter.avatar = info.userImg;
          }
          return invite;
        }, function () { return invite; });
      };
      var fail = function (error) {
        finish(false, "ROOM_INVITE_HOST_ERROR", error && error.message ? error.message : String(error), null);
      };
      try {
        Promise.resolve(online.takeInviteInfo({ timeoutMs: timeoutMs })).then(function (result) {
          if (!result || result.ok !== true) {
            finish(false, result && result.error && result.error.code, result && result.error && result.error.message, null);
            return;
          }
          fill(normalize(result.data && result.data.invite)).then(function (invite) { finish(true, "", "", invite); }, fail);
        }, fail);
      } catch (error) {
        fail(error);
      }
    },

    /** Notifies the host of entering/leaving a Room and relays the result to C# over the chat group result channel; host exceptions and rejections converge to stable error codes. */
    hostRoomRequest: function (handle, requestId, command, roomId) {
      var finish = function (ok, code, message) {
        CysjOnlineBridge.emit(handle, "chat_group_result", {
          request_id: requestId,
          ok: ok,
          error_code: code || "",
          message: message || ""
        });
      };
      var online = CysjOnlineBridge.hostRoomOnline();
      if (!online) {
        finish(false, "HOST_ROOM_UNAVAILABLE", "Builda host does not provide room notifications");
        return;
      }
      if (command !== "enterRoom" && command !== "leaveRoom") {
        finish(false, "HOST_ROOM_COMMAND_INVALID", "Unknown host room command");
        return;
      }
      try {
        Promise.resolve(online[command]({ roomId: roomId })).then(function (result) {
          if (result && result.ok === true) finish(true, "", "");
          else finish(false, result && result.error && result.error.code, result && result.error && result.error.message);
        }, function (error) {
          finish(false, "HOST_ROOM_ERROR", error && error.message ? error.message : String(error));
        });
      } catch (error) {
        finish(false, "HOST_ROOM_ERROR", error && error.message ? error.message : String(error));
      }
    },

    /** Subscribes to host chat messages and relays each one to C#; returns 0 when an older host lacks onChatMessage. Repeated subscriptions are idempotent. */
    chatMessageSubscribe: function (handle) {
      var online = CysjOnlineBridge.hostOnline();
      if (!online || typeof online.onChatMessage !== "function") return 0;
      if (typeof CysjOnlineBridge.chatMessageOffs[handle] === "function") return 1;
      var listener = function (message) {
        message = message || {};
        CysjOnlineBridge.emit(handle, "chat_message", {
          group_id: String(message.groupId || ""),
          team_id: Number(message.teamId) || 0,
          sender_id: String(message.senderId == null ? "" : message.senderId),
          text: String(message.text == null ? "" : message.text)
        });
      };
      try {
        var off = online.onChatMessage(listener);
        CysjOnlineBridge.chatMessageOffs[handle] = typeof off === "function" ? off : function () {
          if (typeof online.offChatMessage === "function") online.offChatMessage(listener);
        };
        return 1;
      } catch (error) {
        return 0;
      }
    },

    chatMessageUnsubscribe: function (handle) {
      var off = CysjOnlineBridge.chatMessageOffs[handle];
      delete CysjOnlineBridge.chatMessageOffs[handle];
      if (typeof off === "function") {
        try { off(); } catch (error) {}
      }
    },

    /** Calls the host group join/quit and relays the result to C#; host exceptions and rejections converge to stable error codes. */
    chatGroupRequest: function (handle, requestId, command, groupId, teamId) {
      var finish = function (ok, code, message) {
        CysjOnlineBridge.emit(handle, "chat_group_result", {
          request_id: requestId,
          ok: ok,
          error_code: code || "",
          message: message || ""
        });
      };
      var online = CysjOnlineBridge.hostOnline();
      if (!online) {
        finish(false, "CHAT_GROUP_UNAVAILABLE", "Builda host does not provide chat groups");
        return;
      }
      if (command !== "joinChatGroup" && command !== "quitChatGroup") {
        finish(false, "CHAT_GROUP_COMMAND_INVALID", "Unknown chat group command");
        return;
      }
      try {
        Promise.resolve(online[command]({ groupId: groupId, teamId: teamId })).then(function (result) {
          if (result && result.ok === true) finish(true, "", "");
          else finish(false, result && result.error && result.error.code, result && result.error && result.error.message);
        }, function (error) {
          finish(false, "CHAT_GROUP_HOST_ERROR", error && error.message ? error.message : String(error));
        });
      } catch (error) {
        finish(false, "CHAT_GROUP_HOST_ERROR", error && error.message ? error.message : String(error));
      }
    }
  },

  CysjOnline_SetCallback__deps: ['$CysjOnlineBridge'],
  CysjOnline_SetCallback: function (callback) {
    CysjOnlineBridge.callback = callback;
  },
  CysjOnline_GatewayConnect__deps: ['$CysjOnlineBridge'],
  CysjOnline_GatewayConnect: function (handle, urlPtr) {
    CysjOnlineBridge.gatewayConnect(handle, UTF8ToString(urlPtr));
  },
  CysjOnline_GatewaySend__deps: ['$CysjOnlineBridge'],
  CysjOnline_GatewaySend: function (handle, textPtr) {
    CysjOnlineBridge.gatewaySend(handle, UTF8ToString(textPtr));
  },
  CysjOnline_GatewayClose__deps: ['$CysjOnlineBridge'],
  CysjOnline_GatewayClose: function (handle, reasonPtr) {
    CysjOnlineBridge.gatewayClose(handle, UTF8ToString(reasonPtr));
  },
  CysjOnline_RoomConnect__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomConnect: function (handle, iceServersPtr, relayOnly) {
    CysjOnlineBridge.roomConnect(handle, UTF8ToString(iceServersPtr), relayOnly === 1);
  },
  CysjOnline_RoomSetRemoteAnswer__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomSetRemoteAnswer: function (handle, answerPtr) {
    CysjOnlineBridge.roomSetRemoteAnswer(handle, UTF8ToString(answerPtr));
  },
  CysjOnline_RoomSend__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomSend: function (handle, channelPtr, framePtr) {
    CysjOnlineBridge.roomSend(handle, UTF8ToString(channelPtr), UTF8ToString(framePtr));
  },
  CysjOnline_RoomClose__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomClose: function (handle, reasonPtr) {
    CysjOnlineBridge.roomClose(handle, UTF8ToString(reasonPtr));
  },
  CysjOnline_RoomWebSocketConnect__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomWebSocketConnect: function (handle, urlPtr, authPtr) {
    CysjOnlineBridge.roomWebSocketConnect(handle, UTF8ToString(urlPtr), UTF8ToString(authPtr));
  },
  CysjOnline_RoomWebSocketSend__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomWebSocketSend: function (handle, channelPtr, framePtr) {
    CysjOnlineBridge.roomWebSocketSend(handle, UTF8ToString(channelPtr), UTF8ToString(framePtr));
  },
  CysjOnline_RoomWebSocketClose__deps: ['$CysjOnlineBridge'],
  CysjOnline_RoomWebSocketClose: function (handle, reasonPtr) {
    CysjOnlineBridge.roomWebSocketClose(handle, UTF8ToString(reasonPtr));
  },
  CysjOnline_ChatGroupAvailable__deps: ['$CysjOnlineBridge'],
  CysjOnline_ChatGroupAvailable: function () {
    return CysjOnlineBridge.chatGroupAvailable();
  },
  CysjOnline_ChatGroupRequest__deps: ['$CysjOnlineBridge'],
  CysjOnline_ChatGroupRequest: function (handle, requestId, commandPtr, groupIdPtr, teamId) {
    CysjOnlineBridge.chatGroupRequest(handle, requestId, UTF8ToString(commandPtr), UTF8ToString(groupIdPtr), teamId);
  },
  CysjOnline_HostRoomAvailable__deps: ['$CysjOnlineBridge'],
  CysjOnline_HostRoomAvailable: function () {
    return CysjOnlineBridge.hostRoomAvailable();
  },
  CysjOnline_HostRoomRequest__deps: ['$CysjOnlineBridge'],
  CysjOnline_HostRoomRequest: function (handle, requestId, commandPtr, roomIdPtr) {
    CysjOnlineBridge.hostRoomRequest(handle, requestId, UTF8ToString(commandPtr), UTF8ToString(roomIdPtr));
  },
  CysjOnline_HostRoomInviteAvailable__deps: ['$CysjOnlineBridge'],
  CysjOnline_HostRoomInviteAvailable: function () {
    return CysjOnlineBridge.hostRoomInviteAvailable();
  },
  CysjOnline_HostRoomInviteTake__deps: ['$CysjOnlineBridge'],
  CysjOnline_HostRoomInviteTake: function (handle, requestId, timeoutMs) {
    CysjOnlineBridge.hostRoomInviteTake(handle, requestId, timeoutMs);
  },
  CysjOnline_ChatMessageSubscribe__deps: ['$CysjOnlineBridge'],
  CysjOnline_ChatMessageSubscribe: function (handle) {
    return CysjOnlineBridge.chatMessageSubscribe(handle);
  },
  CysjOnline_ChatMessageUnsubscribe__deps: ['$CysjOnlineBridge'],
  CysjOnline_ChatMessageUnsubscribe: function (handle) {
    CysjOnlineBridge.chatMessageUnsubscribe(handle);
  }
});
