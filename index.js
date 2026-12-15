(function () {
  "use strict";

  const { metro, commands, logger } = vendetta;

  const POLL_INTERVAL = 4000;
  const MAX_LISTED = 30;
  const MSG_LIMIT = 1900;

  let VoiceStateStore, UserStore, ChannelStore, GuildStore, GuildMemberStore;
  let FluxDispatcher, messageUtil;
  let unregisterSee = null, unregisterDebug = null;
  let pollTimer = null;
  let lastViewerIds = [];
  let watchedUserId = null;

  const debugInfo = {
    storeName: null,
    methodUsed: null,
    lastError: null,
    lastKey: null,
    allStores: [],
    scanResults: []
  };

  function findStore(name) {
    try { return metro.findByStoreName(name); } catch (e) { return null; }
  }

  function findStreamStores() {
    const found = [];
    const candidates = [
      "ApplicationStreamingStore",
      "StreamerModeStore",
      "RTCStreamStore",
      "StreamStore",
      "VoiceChannelEffectStore",
      "StageChannelStore",
      "VoiceStateStore",
      "MediaEngineStore",
      "PermissionsStore"
    ];
    candidates.forEach(function (name) {
      const s = findStore(name);
      if (s) found.push({ name: name, store: s });
    });
    const propSets = [
      ["getViewerIds"],
      ["getAllApplicationStreams"],
      ["getStreamerActiveStreamMetadata"],
      ["getStreamForUser"],
      ["getViewerIdsForStream"],
      ["getMediaSessionId"]
    ];
    propSets.forEach(function (props) {
      try {
        const s = metro.findByProps.apply(metro, props);
        if (s) found.push({ name: "(props:" + props[0] + ")", store: s });
      } catch (e) {}
    });
    return found;
  }

  function currentUser() {
    try { return UserStore.getCurrentUser(); } catch (e) { return null; }
  }

  function voiceStateFor(userId) {
    try { return VoiceStateStore.getVoiceStateForUser(userId) || null; } catch (e) { return null; }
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

  function buildKeys(guildId, channelId, userId) {
    const g = guildId || "call";
    return [
      g + ":" + channelId + ":" + userId,
      channelId + ":" + userId,
      userId + ":" + channelId,
      channelId,
      g + ":" + userId,
      userId,
      g + ":" + channelId,
      "call:" + channelId + ":" + userId,
      "dm:" + channelId + ":" + userId,
      "private:" + channelId + ":" + userId
    ];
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

  function getViewerIdsFromStore(store, key) {
    if (!store) return null;
    const methods = ["getViewerIds", "getViewerIdsForStream", "getStreamViewerIds"];
    for (let i = 0; i < methods.length; i++) {
      const m = methods[i];
      if (typeof store[m] === "function") {
        try {
          const v = store[m](key);
          const ex = extractViewers(v);
          if (ex && ex.length > 0) {
            debugInfo.methodUsed = m;
            debugInfo.lastKey = key;
            return ex;
          }
          if (ex) debugInfo.lastError = m + " returned empty";
        } catch (e) {
          debugInfo.lastError = m + ": " + (e && e.message ? e.message : e);
        }
      }
    }
    if (typeof store.getAllApplicationStreams === "function") {
      try {
        const all = store.getAllApplicationStreams() || {};
        const s = all[key];
        if (s) {
          const ex = extractViewers(s);
          if (ex) {
            debugInfo.methodUsed = "getAllApplicationStreams";
            debugInfo.lastKey = key;
            return ex;
          }
        }
      } catch (e) { debugInfo.lastError = "getAllApplicationStreams: " + (e && e.message ? e.message : e); }
    }
    if (typeof store.getStreamForUser === "function") {
      try {
        const s = store.getStreamForUser(key);
        if (s) {
          const ex = extractViewers(s);
          if (ex) {
            debugInfo.methodUsed = "getStreamForUser";
            debugInfo.lastKey = key;
            return ex;
          }
        }
      } catch (e) { debugInfo.lastError = "getStreamForUser: " + (e && e.message ? e.message : e); }
    }
    return null;
  }

  function getViewerIds(guildId, channelId, userId) {
    const stores = debugInfo.allStores;
    const keys = buildKeys(guildId, channelId, userId);
    for (let s = 0; s < stores.length; s++) {
      const entry = stores[s];
      for (let k = 0; k < keys.length; k++) {
        const result = getViewerIdsFromStore(entry.store, keys[k]);
        if (result && result.length > 0) {
          debugInfo.storeName = entry.name;
          return result;
        }
      }
    }
    return null;
  }

  function deepScanForViewers(obj, depth, path, results) {
    if (!obj || depth > 3 || typeof obj !== "object") return;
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
        deepScanForViewers(v, depth + 1, path + "." + k, results);
      }
    }
  }

  function scanAllStores() {
    const results = [];
    const stores = debugInfo.allStores;
    for (let s = 0; s < stores.length; s++) {
      const store = stores[s].store;
      if (!store) continue;
      deepScanForViewers(store, 0, stores[s].name, results);
    }
    return results;
  }

  function buildReportFor(targetId) {
    const me = currentUser();
    if (!me) return "❌ Could not read your own account from the app.";

    const isSelf = !targetId || targetId === me.id;
    const vs = voiceStateFor(targetId || me.id);
    const who = isSelf ? "You" : userName(targetId, vs && vs.guildId);

    if (!vs || !vs.channelId) {
      return "⚪ " + (isSelf ? "You are" : who + " is") + " not in a voice channel right now.";
    }

    const lines = [
      "📺 **Stream Viewers**",
      "🔊 **Channel:** " + channelName(vs.channelId),
      "🏠 **Server:** " + guildName(vs.guildId)
    ];

    if (!vs.selfStream) {
      lines.push("", "⚪ " + (isSelf ? "You are" : who + " is") +
        " in this channel but not streaming right now.");
      return lines.join("\n");
    }

    const ids = getViewerIds(vs.guildId, vs.channelId, targetId || me.id);

    lines.push("");
    if (ids === null) {
      lines.push("⚠️ Could not read the viewer list.");
      lines.push("Run /seestreamdebug and send me the output.");
      return lines.join("\n");
    }

    const others = ids.filter(function (id) { return id !== (targetId || me.id); });
    lines.push("👀 **Watching now (" + others.length + "):**");
    if (!others.length) {
      lines.push("No one is watching yet.");
      lines.push("(Key: `" + (debugInfo.lastKey || "?") + "`)");
    } else {
      others.slice(0, MAX_LISTED).forEach(function (id) {
        lines.push("• " + userName(id, vs.guildId));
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
    const ids = getViewerIds(vs.guildId, vs.channelId, targetId);
    if (ids === null) return;

    const others = ids.filter(function (id) { return id !== targetId; });
    const newOnes = others.filter(function (id) { return lastViewerIds.indexOf(id) === -1; });
    const left = lastViewerIds.filter(function (id) { return others.indexOf(id) === -1; });
    const label = targetId === me.id ? "your stream" : userName(targetId, vs.guildId) + "'s stream";

    newOnes.forEach(function (id) {
      notify("👀 " + userName(id, vs.guildId) + " started watching " + label);
    });
    left.forEach(function (id) {
      notify("➡️ " + userName(id, vs.guildId) + " stopped watching " + label);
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

  function onVoiceStateUpdates() {}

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
    try { vendetta.ui.toasts.showToast("Stream Viewers: could not show reply"); } catch (e) {}
  }

  function step(errors, label, fn) {
    try { fn(); } catch (e) {
      errors.push(label + ": " + (e && e.message ? e.message : e));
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
      reply(ctx, "❌ Stream Viewers error: " + (e && e.message ? e.message : e));
    }
  }

  function executeDebug(args, ctx) {
    const lines = [
      "🛠️ **Stream Viewers — debug**",
      "Stores checked: " + debugInfo.allStores.map(function (x) { return x.name; }).join(", "),
      "Store that worked: " + (debugInfo.storeName || "none"),
      "Method that worked: " + (debugInfo.methodUsed || "none yet"),
      "Last key: " + (debugInfo.lastKey || "none"),
      "Last error: " + (debugInfo.lastError || "none"),
      "Polling: " + (pollTimer ? "yes" : "no"),
      "Watched user: " + (watchedUserId || "(self)")
    ];

    const found = scanAllStores();
    if (found.length) {
      lines.push("");
      lines.push("🔍 **Viewer-like fields found (" + found.length + "):**");
      found.slice(0, 8).forEach(function (f) {
        let preview = "";
        try { preview = JSON.stringify(f.value).slice(0, 160); } catch (e) { preview = String(f.value); }
        lines.push("• `" + f.path + "` = " + preview);
      });
    } else {
      lines.push("");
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
        if (!VoiceStateStore) throw new Error("VoiceStateStore not found");
        if (!UserStore) throw new Error("UserStore not found");
      });

      step(errors, "stream-stores", function () {
        debugInfo.allStores = findStreamStores();
        if (!debugInfo.allStores.length) throw new Error("no stream store found");
      });

      step(errors, "events", function () {
        if (FluxDispatcher) {
          FluxDispatcher.subscribe("VOICE_STATE_UPDATES", onVoiceStateUpdates);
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

      try {
        vendetta.ui.toasts.showToast(errors.length
          ? "Stream Viewers ⚠️ " + errors.join(" | ")
          : "Stream Viewers ✅ ready — use /seestream");
      } catch (e) {}
    },

    onUnload: function () {
      try { if (FluxDispatcher) FluxDispatcher.unsubscribe("VOICE_STATE_UPDATES", onVoiceStateUpdates); } catch (e) {}
      try { if (unregisterSee) unregisterSee(); } catch (e) {}
      try { if (unregisterDebug) unregisterDebug(); } catch (e) {}
      stopPolling();
    }
  };
})();
