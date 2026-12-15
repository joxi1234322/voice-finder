(function () {
  "use strict";

  const { metro, commands, logger } = vendetta;

  const POLL_INTERVAL = 4000;
  const MAX_LISTED = 30;
  const MSG_LIMIT = 1900;
  const STREAM_EVENTS = ["STREAM_CREATE", "STREAM_UPDATE", "STREAM_DELETE"];

  let VoiceStateStore, UserStore, ChannelStore, GuildStore, GuildMemberStore;
  let FluxDispatcher, messageUtil, streamKeyUtil;
  let unregisterSee = null, unregisterDebug = null;
  let pollTimer = null, debounceTimer = null;
  let lastViewerIds = [];
  let watchedUserId = null;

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
  // could not be read at all.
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

  function buildReportFor(targetId) {
    const me = currentUser();
    if (!me) return "❌ Could not read your own account from the app.";

    const ownerId = targetId || me.id;
    const isSelf = ownerId === me.id;
    const vs = voiceStateFor(ownerId);
    const gid = vs && vs.channelId ? guildIdOf(vs) : null;
    const who = isSelf ? "You" : userName(ownerId, gid);

    if (!vs || !vs.channelId) {
      return "⚪ " + (isSelf ? "You are" : who + " is") + " not in a voice channel right now.";
    }

    const lines = [
      "📺 **Stream Viewers**",
      "🔊 **Channel:** " + channelName(vs.channelId),
      "🏠 **Server:** " + guildName(gid)
    ];

    if (!vs.selfStream) {
      lines.push("", "⚪ " + (isSelf ? "You are" : who + " is") +
        " in this channel but not streaming right now.");
      return lines.join("\n");
    }

    const ids = getViewerIds(gid, vs.channelId, ownerId);

    lines.push("");
    if (ids === null) {
      lines.push("⚠️ Could not read the viewer list.");
      lines.push("Run /seestreamdebug and send me the output.");
      return lines.join("\n");
    }

    const others = ids.filter(function (id) { return id !== ownerId; });
    lines.push("👀 **Watching now (" + others.length + "):**");
    if (!others.length) {
      lines.push("No one is watching yet.");
    } else {
      others.slice(0, MAX_LISTED).forEach(function (id) {
        lines.push("• " + userName(id, gid));
      });
      if (others.length > MAX_LISTED) lines.push("…and " + (others.length - MAX_LISTED) + " more");
    }
    return lines.join("\n");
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
      reply(ctx, buildReportFor(targetId));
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
      try {
        if (FluxDispatcher) {
          STREAM_EVENTS.forEach(function (ev) { FluxDispatcher.unsubscribe(ev, onStreamEvent); });
        }
      } catch (e) {}
      try { if (unregisterSee) unregisterSee(); } catch (e) {}
      try { if (unregisterDebug) unregisterDebug(); } catch (e) {}
      stopPolling();
    }
  };
})();
