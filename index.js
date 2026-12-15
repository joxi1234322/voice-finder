(function () {
  "use strict";

  const { metro, commands, logger } = vendetta;

  const POLL_INTERVAL = 4000;
  const MAX_LISTED = 30;
  const MSG_LIMIT = 1900;
  const STREAM_EVENTS = ["STREAM_CREATE", "STREAM_UPDATE", "STREAM_DELETE"];
  const PEEK_TIMEOUT = 4000;
  const PEEK_SETTLE = 800;
  const PEEK_COOLDOWN = 10000;
  const OP_STREAM_DELETE = 19;
  const OP_STREAM_WATCH = 20;

  let VoiceStateStore, UserStore, ChannelStore, GuildStore, GuildMemberStore;
  let FluxDispatcher, messageUtil, streamKeyUtil;
  let unregisterSee = null, unregisterDebug = null;
  let pollTimer = null, debounceTimer = null;
  let lastViewerIds = [];
  let watchedUserId = null;
  let activePeek = null, lastPeekAt = 0;

  const debugInfo = {
    storeName: null,
    methodUsed: null,
    lastError: null,
    lastKey: null,
    lastTried: [],
    allStores: []
  };

  function msg(e) {
    return e && e.message ? e.message : String(e);
  }

  function findStore(name) {
    try { return metro.findByStoreName(name); } catch (e) { return null; }
  }

  function findStreamStores() {
    const found = [];
    function add(name, store) {
      if (!store) return;
      for (let i = 0; i < found.length; i++) {
        if (found[i].store === store) return;
      }
      found.push({ name: name, store: store });
    }
    ["ApplicationStreamingStore", "RTCStreamStore", "StreamStore"].forEach(function (name) {
      add(name, findStore(name));
    });
    ["getViewerIds", "getAllApplicationStreams", "getAllActiveStreams"].forEach(function (p) {
      try { add("(props:" + p + ")", metro.findByProps(p)); } catch (e) {}
    });
    return found;
  }

  function currentUser() {
    try { return UserStore.getCurrentUser(); } catch (e) { return null; }
  }

  function voiceStateFor(userId) {
    try { return VoiceStateStore.getVoiceStateForUser(userId) || null; } catch (e) { return null; }
  }

  function guildIdOf(vs) {
    if (!vs) return null;
    if (vs.guildId) return vs.guildId;
    try {
      const ch = ChannelStore.getChannel(vs.channelId);
      return (ch && (ch.guild_id || ch.guildId)) || null;
    } catch (e) { return null; }
  }

  function userName(userId, guildId) {
    let nick = null;
    try {
      if (guildId && GuildMemberStore) nick = GuildMemberStore.getNick(guildId, userId);
    } catch (e) {}
    let u = null;
    try { u = UserStore.getUser(userId); } catch (e) {}
    return nick || (u && (u.globalName || u.username)) || userId;
  }

  function channelName(channelId) {
    try {
      const ch = ChannelStore.getChannel(channelId);
      return (ch && ch.name) || "Unknown channel";
    } catch (e) { return "Unknown channel"; }
  }

  function guildName(guildId) {
    if (!guildId) return "Direct Messages";
    try {
      const g = GuildStore.getGuild(guildId);
      return (g && g.name) || "Unknown server";
    } catch (e) { return "Unknown server"; }
  }

  // Discord stream keys look like:
  //   guild:<guildId>:<channelId>:<ownerId>
  //   call:<channelId>:<ownerId>
  function encodeKey(st) {
    try {
      if (streamKeyUtil && typeof streamKeyUtil.encodeStreamKey === "function") {
        const k = streamKeyUtil.encodeStreamKey(st);
        if (typeof k === "string" && k) return k;
      }
    } catch (e) {}
    const type = st.streamType || (st.guildId ? "guild" : "call");
    return st.guildId
      ? [type, st.guildId, st.channelId, st.ownerId].join(":")
      : [type, st.channelId, st.ownerId].join(":");
  }

  function listStreams(store) {
    const out = [];
    ["getAllApplicationStreams", "getAllActiveStreams"].forEach(function (m) {
      if (!store || typeof store[m] !== "function") return;
      try {
        const r = store[m]();
        if (Array.isArray(r)) {
          r.forEach(function (x) { out.push(x); });
        } else if (r && typeof r === "object") {
          Object.keys(r).forEach(function (k) { out.push(r[k]); });
        }
      } catch (e) { debugInfo.lastError = m + ": " + msg(e); }
    });
    return out;
  }

  function candidateKeys(guildId, channelId, userId) {
    const keys = [];
    function add(k) { if (k && keys.indexOf(k) === -1) keys.push(k); }

    debugInfo.allStores.forEach(function (entry) {
      const store = entry.store;

      listStreams(store).forEach(function (st) {
        if (st && st.ownerId === userId && st.channelId === channelId) add(encodeKey(st));
      });

      ["getAnyStreamForUser", "getActiveStreamForUser", "getStreamForUser"].forEach(function (m) {
        if (typeof store[m] !== "function") return;
        try {
          const st = store[m](userId, guildId || undefined);
          if (st && (!st.channelId || st.channelId === channelId)) {
            add(encodeKey({
              streamType: st.streamType,
              guildId: st.guildId !== undefined ? st.guildId : guildId,
              channelId: st.channelId || channelId,
              ownerId: st.ownerId || userId
            }));
          }
        } catch (e) { debugInfo.lastError = m + ": " + msg(e); }
      });
    });

    add(encodeKey({
      streamType: guildId ? "guild" : "call",
      guildId: guildId,
      channelId: channelId,
      ownerId: userId
    }));
    return keys;
  }

  function extractViewers(obj) {
    if (!obj) return null;
    if (Array.isArray(obj)) return obj.slice();
    if (typeof obj === "object") {
      const v = obj.viewerIds || obj.viewers || obj.viewer_ids || obj.viewerList;
      if (v) return Array.isArray(v) ? v.slice() : Object.keys(v);
    }
    return null;
  }

  // Returns an array (possibly EMPTY = nobody watching) or null if the list
  // could not be read at all. Only meaningful if you own or watch the stream.
  function getViewerIds(guildId, channelId, userId) {
    const keys = candidateKeys(guildId, channelId, userId);
    debugInfo.lastTried = keys;
    let readOk = false;

    for (let s = 0; s < debugInfo.allStores.length; s++) {
      const entry = debugInfo.allStores[s];
      if (typeof entry.store.getViewerIds !== "function") continue;
      for (let k = 0; k < keys.length; k++) {
        try {
          const ex = extractViewers(entry.store.getViewerIds(keys[k]));
          if (ex) {
            debugInfo.storeName = entry.name;
            debugInfo.methodUsed = "getViewerIds";
            debugInfo.lastKey = keys[k];
            if (ex.length > 0) return ex;
            readOk = true;
          }
        } catch (e) { debugInfo.lastError = "getViewerIds: " + msg(e); }
      }
    }
    return readOk ? [] : null;
  }

  // "this" = already watching the target, "other" = watching someone else.
  function watchingState(ownerId, myId, guildId, channelId) {
    let other = false;
    for (let s = 0; s < debugInfo.allStores.length; s++) {
      const store = debugInfo.allStores[s].store;
      if (typeof store.getAllActiveStreams !== "function") continue;
      try {
        const active = Object.values(store.getAllActiveStreams() || {});
        for (let i = 0; i < active.length; i++) {
          if (!active[i]) continue;
          if (active[i].ownerId === ownerId) return "this";
          if (active[i].ownerId !== myId) other = true;
        }
      } catch (e) { debugInfo.lastError = "getAllActiveStreams: " + msg(e); }
    }
    const ids = getViewerIds(guildId, channelId, ownerId);
    if (ids && ids.indexOf(myId) !== -1) return "this";
    return other ? "other" : null;
  }

  function gatewaySocket() {
    try {
      const store = findStore("GatewayConnectionStore") || metro.findByProps("getSocket");
      const socket = store && store.getSocket();
      return socket && typeof socket.send === "function" ? socket : null;
    } catch (e) {
      debugInfo.lastError = "socket: " + msg(e);
      return null;
    }
  }

  function finishPeek(error) {
    const p = activePeek;
    if (!p) return;
    activePeek = null;
    clearTimeout(p.timeout);
    clearTimeout(p.settle);
    try {
      p.socket.send(OP_STREAM_DELETE, { stream_key: p.key });
    } catch (e) {
      error = "Could not leave the stream, close it manually (" + msg(e) + ")";
    }
    if (error) debugInfo.lastError = "peek: " + error;
    try { p.done(p.ids, error); } catch (e) { debugInfo.lastError = "peek: " + msg(e); }
  }

  function onPeekData(ev) {
    const p = activePeek;
    if (!p || !ev || (ev.streamKey || ev.stream_key) !== p.key) return;
    const ids = ev.viewerIds || ev.viewer_ids;
    if (!ids) return;
    p.ids = ids.slice();
    // Wait a moment for a follow-up update, then leave.
    clearTimeout(p.settle);
    p.settle = setTimeout(function () { finishPeek(null); }, PEEK_SETTLE);
  }

  function onPeekDelete(ev) {
    const p = activePeek;
    if (!p || !ev || (ev.streamKey || ev.stream_key) !== p.key) return;
    finishPeek(p.ids ? null : (ev.reason || "stream closed"));
  }

  // Briefly joins the stream to receive its viewer list, then leaves.
  function peek(key, done) {
    const socket = gatewaySocket();
    if (!socket || !FluxDispatcher) return done(null, "gateway socket or dispatcher not found");
    activePeek = { key: key, socket: socket, done: done, ids: null, settle: null, timeout: null };
    activePeek.timeout = setTimeout(function () {
      finishPeek(activePeek && activePeek.ids ? null : "no reply from Discord");
    }, PEEK_TIMEOUT);
    lastPeekAt = Date.now();
    debugInfo.lastKey = key;
    try { socket.send(OP_STREAM_WATCH, { stream_key: key }); }
    catch (e) { finishPeek(msg(e)); }
  }

  function deepScanForViewers(obj, depth, path, results, seen) {
    if (!obj || depth > 3 || typeof obj !== "object") return;
    if (seen.has(obj)) return;
    seen.add(obj);
    let keys = [];
    try { keys = Object.keys(obj); } catch (e) { return; }
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i];
      let v = null;
      try { v = obj[k]; } catch (e) { continue; }
      if (v && typeof v === "object") {
        if (k.toLowerCase().indexOf("viewer") !== -1) {
          results.push({ path: path + "." + k, value: v });
        }
        deepScanForViewers(v, depth + 1, path + "." + k, results, seen);
      }
    }
  }

  function scanAllStores() {
    const results = [];
    const seen = new WeakSet();
    const stores = debugInfo.allStores;
    for (let s = 0; s < stores.length; s++) {
      if (!stores[s].store) continue;
      deepScanForViewers(stores[s].store, 0, stores[s].name, results, seen);
    }
    return results;
  }

  function viewerBlock(ids, guildId, skip) {
    const others = ids.filter(function (id) { return skip.indexOf(id) === -1; });
    const lines = ["👀 **Watching now (" + others.length + "):**"];
    if (!others.length) lines.push("No one is watching.");
    others.slice(0, MAX_LISTED).forEach(function (id) {
      lines.push("• " + userName(id, guildId));
    });
    if (others.length > MAX_LISTED) lines.push("…and " + (others.length - MAX_LISTED) + " more");
    return lines;
  }

  function sendReport(targetId, send) {
    const me = currentUser();
    if (!me) return send("❌ Could not read your own account from the app.");

    const ownerId = targetId || me.id;
    const isSelf = ownerId === me.id;
    const vs = voiceStateFor(ownerId);
    const gid = vs && vs.channelId ? guildIdOf(vs) : null;
    const who = isSelf ? "You" : userName(ownerId, gid);

    if (!vs || !vs.channelId) {
      return send("⚪ " + (isSelf ? "You are" : who + " is") + " not in a voice channel right now.");
    }

    const head = [
      "📺 **Stream Viewers**",
      "🔊 **Channel:** " + channelName(vs.channelId),
      "🏠 **Server:** " + guildName(gid),
      ""
    ];
    function finish(extra) { send(head.concat(extra).join("\n")); }

    if (!vs.selfStream) {
      return finish(["⚪ " + (isSelf ? "You are" : who + " is") +
        " in this channel but not streaming right now."]);
    }

    const watching = isSelf ? null : watchingState(ownerId, me.id, gid, vs.channelId);

    if (isSelf || watching === "this") {
      const ids = getViewerIds(gid, vs.channelId, ownerId);
      return finish(ids ? viewerBlock(ids, gid, [ownerId])
        : ["⚠️ Could not read the viewer list.", "Run /seestreamdebug and send me the output."]);
    }

    const mine = voiceStateFor(me.id);
    if (!mine || mine.channelId !== vs.channelId) {
      return finish(["⚠️ Viewer list unavailable: join the same voice channel first."]);
    }
    if (watching === "other") {
      return finish(["⚠️ Stop watching the other stream first, then try again."]);
    }
    if (activePeek) return finish(["⏳ A peek is already running."]);
    const wait = Math.ceil((lastPeekAt + PEEK_COOLDOWN - Date.now()) / 1000);
    if (wait > 0) return finish(["⏳ Wait " + wait + "s before peeking again."]);

    peek(candidateKeys(gid, vs.channelId, ownerId)[0], function (ids, error) {
      const out = ids
        ? viewerBlock(ids, gid, [ownerId, me.id])
        : ["⚠️ Peek failed: " + (error || "no data")];
      if (ids && error) out.push("⚠️ " + error);
      finish(out);
    });
  }

  function notify(text) {
    try { vendetta.ui.toasts.showToast(text); } catch (e) {}
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
    if (debounceTimer) { clearTimeout(debounceTimer); debounceTimer = null; }
  }

  function pollTick() {
    const me = currentUser();
    if (!me) return;
    const targetId = watchedUserId || me.id;
    const vs = voiceStateFor(targetId);
    if (!vs || !vs.channelId || !vs.selfStream) {
      lastViewerIds = [];
      return;
    }
    const gid = guildIdOf(vs);
    const ids = getViewerIds(gid, vs.channelId, targetId);
    if (ids === null) return;

    const others = ids.filter(function (id) { return id !== targetId; });
    const newOnes = others.filter(function (id) { return lastViewerIds.indexOf(id) === -1; });
    const left = lastViewerIds.filter(function (id) { return others.indexOf(id) === -1; });
    const label = targetId === me.id ? "your stream" : userName(targetId, gid) + "'s stream";

    newOnes.forEach(function (id) {
      notify("👀 " + userName(id, gid) + " started watching " + label);
    });
    left.forEach(function (id) {
      notify("➡️ " + userName(id, gid) + " stopped watching " + label);
    });
    lastViewerIds = others;
  }

  function startPolling(targetId) {
    if (pollTimer) clearInterval(pollTimer);
    watchedUserId = targetId || null;
    lastViewerIds = [];
    pollTimer = setInterval(pollTick, POLL_INTERVAL);
    pollTick();
  }

  // Re-check shortly after Discord reports a stream change, instead of waiting
  // for the next 4s tick.
  function onStreamEvent() {
    if (debounceTimer) clearTimeout(debounceTimer);
    debounceTimer = setTimeout(function () {
      debounceTimer = null;
      try { pollTick(); } catch (e) {}
    }, 300);
  }

  function splitMessage(text) {
    const parts = [];
    let cur = "";
    text.split("\n").forEach(function (rawLine) {
      let line = rawLine;
      while (line.length > MSG_LIMIT) {
        if (cur) { parts.push(cur); cur = ""; }
        parts.push(line.slice(0, MSG_LIMIT));
        line = line.slice(MSG_LIMIT);
      }
      if (cur && (cur.length + 1 + line.length) > MSG_LIMIT) {
        parts.push(cur);
        cur = line;
      } else {
        cur = cur ? cur + "\n" + line : line;
      }
    });
    if (cur) parts.push(cur);
    return parts;
  }

  function reply(ctx, text) {
    const channelId = ctx && ctx.channel && ctx.channel.id;
    if (messageUtil && channelId) {
      splitMessage(text).forEach(function (part) {
        messageUtil.sendBotMessage(channelId, part);
      });
      return;
    }
    notify("Stream Viewers: could not show reply");
  }

  function step(errors, label, fn) {
    try { fn(); } catch (e) {
      errors.push(label + ": " + msg(e));
      try { logger.error("[StreamViewers] " + label + " failed", e); } catch (e2) {}
    }
  }

  function getArg(args, name) {
    if (Array.isArray(args)) {
      const a = args.find(function (x) { return x && x.name === name; });
      return a ? a.value : undefined;
    }
    return args ? args[name] : undefined;
  }

  function parseUserId(input) {
    const s = String(input || "").trim();
    const m = s.match(/<@!?(\d+)>/);
    if (m) return m[1];
    const d = s.replace(/\D/g, "");
    return /^\d{15,21}$/.test(d) ? d : null;
  }

  function executeSeeStream(args, ctx) {
    try {
      const raw = getArg(args, "user");
      let targetId = null;
      if (raw) {
        targetId = parseUserId(raw);
        if (!targetId) {
          reply(ctx, "❌ Give a valid user ID or @mention, or leave empty for yourself.");
          return;
        }
      }
      sendReport(targetId, function (text) { reply(ctx, text); });
    } catch (e) {
      reply(ctx, "❌ Stream Viewers error: " + msg(e));
    }
  }

  function executeDebug(args, ctx) {
    const lines = [
      "🛠️ **Stream Viewers — debug**",
      "Stores checked: " + debugInfo.allStores.map(function (x) { return x.name; }).join(", "),
      "Store that worked: " + (debugInfo.storeName || "none"),
      "Method that worked: " + (debugInfo.methodUsed || "none yet"),
      "Last key: " + (debugInfo.lastKey || "none"),
      "Keys tried: " + (debugInfo.lastTried.length ? debugInfo.lastTried.join(" | ") : "none"),
      "Last error: " + (debugInfo.lastError || "none"),
      "Gateway socket: " + (gatewaySocket() ? "found" : "missing"),
      "Polling: " + (pollTimer ? "yes" : "no"),
      "Watched user: " + (watchedUserId || "(self)")
    ];

    debugInfo.allStores.forEach(function (entry) {
      const streams = listStreams(entry.store);
      if (!streams.length) return;
      lines.push("");
      lines.push("📡 **Streams in `" + entry.name + "` (" + streams.length + "):**");
      streams.slice(0, 5).forEach(function (st) {
        let k = "?";
        try { k = encodeKey(st); } catch (e) {}
        lines.push("• `" + k + "`");
      });
    });

    const found = scanAllStores();
    lines.push("");
    if (found.length) {
      lines.push("🔍 **Viewer-like fields found (" + found.length + "):**");
      found.slice(0, 8).forEach(function (f) {
        let preview = "";
        try { preview = JSON.stringify(f.value).slice(0, 160); } catch (e) { preview = String(f.value); }
        lines.push("• `" + f.path + "` = " + preview);
      });
    } else {
      lines.push("🔍 No viewer-like fields found in any store.");
    }

    reply(ctx, lines.join("\n"));
  }

  return {
    onLoad: function () {
      const errors = [];

      step(errors, "stores", function () {
        VoiceStateStore = findStore("VoiceStateStore");
        UserStore = findStore("UserStore");
        ChannelStore = findStore("ChannelStore");
        GuildStore = findStore("GuildStore");
        GuildMemberStore = findStore("GuildMemberStore");
        FluxDispatcher = (metro.common && metro.common.FluxDispatcher) ||
          metro.findByProps("subscribe", "dispatch");
        messageUtil = metro.findByProps("sendBotMessage");
        try { streamKeyUtil = metro.findByProps("encodeStreamKey"); } catch (e) { streamKeyUtil = null; }
        if (!VoiceStateStore) throw new Error("VoiceStateStore not found");
        if (!UserStore) throw new Error("UserStore not found");
      });

      step(errors, "stream-stores", function () {
        debugInfo.allStores = findStreamStores();
        if (!debugInfo.allStores.length) throw new Error("no stream store found");
      });

      step(errors, "events", function () {
        if (FluxDispatcher) {
          STREAM_EVENTS.forEach(function (ev) { FluxDispatcher.subscribe(ev, onStreamEvent); });
          FluxDispatcher.subscribe("STREAM_CREATE", onPeekData);
          FluxDispatcher.subscribe("STREAM_UPDATE", onPeekData);
          FluxDispatcher.subscribe("STREAM_DELETE", onPeekDelete);
        }
      });

      step(errors, "command-see", function () {
        unregisterSee = commands.registerCommand({
          name: "seestream",
          displayName: "seestream",
          description: "Show who is watching your stream (or another user's)",
          displayDescription: "Show who is watching your stream (or another user's)",
          options: [{
            name: "user",
            displayName: "user",
            description: "Optional: user ID or @mention",
            displayDescription: "Optional: user ID or @mention",
            required: false,
            type: 3
          }],
          applicationId: "-1",
          inputType: 1,
          type: 1,
          execute: executeSeeStream
        });
      });

      step(errors, "command-debug", function () {
        unregisterDebug = commands.registerCommand({
          name: "seestreamdebug",
          displayName: "seestreamdebug",
          description: "Debug info for Stream Viewers",
          displayDescription: "Debug info for Stream Viewers",
          options: [],
          applicationId: "-1",
          inputType: 1,
          type: 1,
          execute: executeDebug
        });
      });

      step(errors, "start", function () {
        startPolling(null);
      });

      notify(errors.length
        ? "Stream Viewers ⚠️ " + errors.join(" | ")
        : "Stream Viewers ✅ ready — use /seestream");
    },

    onUnload: function () {
      finishPeek("plugin unloaded");
      try {
        if (FluxDispatcher) {
          STREAM_EVENTS.forEach(function (ev) { FluxDispatcher.unsubscribe(ev, onStreamEvent); });
          FluxDispatcher.unsubscribe("STREAM_CREATE", onPeekData);
          FluxDispatcher.unsubscribe("STREAM_UPDATE", onPeekData);
          FluxDispatcher.unsubscribe("STREAM_DELETE", onPeekDelete);
        }
      } catch (e) {}
      try { if (unregisterSee) unregisterSee(); } catch (e) {}
      try { if (unregisterDebug) unregisterDebug(); } catch (e) {}
      stopPolling();
    }
  };
})();
