(function () {
  "use strict";

  const { metro, plugin, commands, logger } = vendetta;

  const POLL_INTERVAL = 5000;  // ms, how often to re-check viewers while you're streaming
  const MAX_LISTED = 30;
  const MSG_LIMIT = 1900;

  let VoiceStateStore, UserStore, ChannelStore, GuildStore, GuildMemberStore;
  let StreamStore, FluxDispatcher, messageUtil;
  let unregisterSee = null, unregisterDebug = null;
  let pollTimer = null;
  let lastViewerIds = [];
  let streaming = false;

  const debugInfo = { storeName: null, methodUsed: null, lastError: null };

  /* ---------- helpers ---------- */

  function findStore(name) {
    try { return metro.findByStoreName(name); } catch (e) { return null; }
  }

  function findStreamStore() {
    const candidates = [
      "ApplicationStreamingStore",
      "StreamerModeStore",
      "RTCStreamStore",
      "StreamStore",
      "VoiceChannelEffectStore"
    ];
    for (let i = 0; i < candidates.length; i++) {
      const s = findStore(candidates[i]);
      if (s) { debugInfo.storeName = candidates[i]; return s; }
    }
    // Fallback: look for a module exposing the methods we actually need
    const propSets = [
      ["getViewerIds"],
      ["getAllApplicationStreams"],
      ["getStreamerActiveStreamMetadata"]
    ];
    for (let i = 0; i < propSets.length; i++) {
      try {
        const s = metro.findByProps.apply(metro, propSets[i]);
        if (s) { debugInfo.storeName = "(found via props: " + propSets[i][0] + ")"; return s; }
      } catch (e) {}
    }
    return null;
  }

  function currentUser() {
    try { return UserStore.getCurrentUser(); } catch (e) { return null; }
  }

  function myVoiceState() {
    const me = currentUser();
    if (!me) return null;
    try { return VoiceStateStore.getVoiceStateForUser(me.id) || null; } catch (e) { return null; }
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

  // Discord builds a stream "key" as guildId (or "call" for DMs) + channelId + userId
  function buildStreamKey(guildId, channelId, userId) {
    return (guildId || "call") + ":" + channelId + ":" + userId;
  }

  // Tries a few known method shapes; returns an array of viewer user IDs, or null if none worked
  function getViewerIds(streamKey) {
    if (!StreamStore) return null;

    try {
      if (typeof StreamStore.getViewerIds === "function") {
        const v = StreamStore.getViewerIds(streamKey);
        if (v) {
          debugInfo.methodUsed = "getViewerIds";
          return Array.isArray(v) ? v.slice() : Object.keys(v);
        }
      }
    } catch (e) { debugInfo.lastError = "getViewerIds: " + (e && e.message ? e.message : e); }

    try {
      if (typeof StreamStore.getAllApplicationStreams === "function") {
        const all = StreamStore.getAllApplicationStreams() || {};
        const s = all[streamKey];
        if (s) {
          debugInfo.methodUsed = "getAllApplicationStreams";
          const viewers = s.viewerIds || s.viewers || null;
          if (viewers) return Array.isArray(viewers) ? viewers.slice() : Object.keys(viewers);
        }
      }
    } catch (e) { debugInfo.lastError = "getAllApplicationStreams: " + (e && e.message ? e.message : e); }

    try {
      if (typeof StreamStore.getStreamerActiveStreamMetadata === "function") {
        const meta = StreamStore.getStreamerActiveStreamMetadata();
        if (meta) {
          debugInfo.methodUsed = "getStreamerActiveStreamMetadata";
          const viewers = meta.viewerIds || meta.viewers || null;
          if (viewers) return Array.isArray(viewers) ? viewers.slice() : Object.keys(viewers);
        }
      }
    } catch (e) { debugInfo.lastError = "getStreamerActiveStreamMetadata: " + (e && e.message ? e.message : e); }

    return null;
  }

  /* ---------- report ---------- */

  function buildReport() {
    const me = currentUser();
    if (!me) return "❌ Could not read your own account from the app.";

    const vs = myVoiceState();
    if (!vs || !vs.channelId) {
      return "⚪ You are not in a voice channel right now.";
    }

    const lines = [
      "📺 **Stream Viewers**",
      "🔊 **Channel:** " + channelName(vs.channelId),
      "🏠 **Server:** " + guildName(vs.guildId)
    ];

    if (!vs.selfStream) {
      lines.push("", "⚪ You are in this channel but not streaming right now.");
      return lines.join("\n");
    }

    const key = buildStreamKey(vs.guildId, vs.channelId, me.id);
    const ids = getViewerIds(key);

    lines.push("");
    if (ids === null) {
      lines.push("⚠️ Could not read the viewer list on this client version.");
      lines.push("Run /seestreamdebug and send me what it shows so I can fix the exact store/method name.");
      return lines.join("\n");
    }

    const others = ids.filter(function (id) { return id !== me.id; });
    lines.push("👀 **Watching now (" + others.length + "):**");
    if (!others.length) {
      lines.push("No one is watching yet.");
    } else {
      others.slice(0, MAX_LISTED).forEach(function (id) {
        lines.push("• " + userName(id, vs.guildId));
      });
      if (others.length > MAX_LISTED) lines.push("…and " + (others.length - MAX_LISTED) + " more");
    }
    return lines.join("\n");
  }

  /* ---------- live polling while streaming ---------- */

  function notify(text) {
    try { vendetta.ui.toasts.showToast(text); } catch (e) {}
  }

  function stopPolling() {
    if (pollTimer) { clearInterval(pollTimer); pollTimer = null; }
    streaming = false;
  }

  function pollTick() {
    const vs = myVoiceState();
    if (!vs || !vs.channelId || !vs.selfStream) {
      stopPolling();
      return;
    }
    const me = currentUser();
    if (!me) return;
    const key = buildStreamKey(vs.guildId, vs.channelId, me.id);
    const ids = getViewerIds(key);
    if (ids === null) return; // can't read viewers on this client build; stay silent, /seestream still works for a static check

    const others = ids.filter(function (id) { return id !== me.id; });
    const newOnes = others.filter(function (id) { return lastViewerIds.indexOf(id) === -1; });
    const left = lastViewerIds.filter(function (id) { return others.indexOf(id) === -1; });

    newOnes.forEach(function (id) {
      notify("👀 " + userName(id, vs.guildId) + " started watching your stream");
    });
    left.forEach(function (id) {
      notify("➡️ " + userName(id, vs.guildId) + " stopped watching");
    });
    lastViewerIds = others;
  }

  function startPolling() {
    if (pollTimer) return;
    streaming = true;
    lastViewerIds = [];
    pollTimer = setInterval(pollTick, POLL_INTERVAL);
    pollTick();
  }

  function onVoiceStateUpdates(payload) {
    try {
      const me = currentUser();
      if (!me) return;
      const list = (payload && payload.voiceStates) || [];
      const mine = list.filter(function (vs) { return vs && vs.userId === me.id; })[0];
      if (!mine) return;
      if (mine.channelId && mine.selfStream && !streaming) {
        startPolling();
      } else if ((!mine.channelId || !mine.selfStream) && streaming) {
        stopPolling();
      }
    } catch (e) {}
  }

  /* ---------- sending replies (local only: only you can see them) ---------- */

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

  /* ---------- plugin lifecycle ---------- */

  function step(errors, label, fn) {
    try {
      fn();
    } catch (e) {
      errors.push(label + ": " + (e && e.message ? e.message : e));
      try { logger.error("[StreamViewers] " + label + " failed", e); } catch (e2) {}
    }
  }

  function executeSeeStream(args, ctx) {
    try {
      reply(ctx, buildReport());
    } catch (e) {
      reply(ctx, "❌ Stream Viewers error: " + (e && e.message ? e.message : e));
    }
  }

  function executeDebug(args, ctx) {
    const lines = [
      "🛠️ **Stream Viewers — debug**",
      "Store found: " + (debugInfo.storeName || "none"),
      "Method that worked: " + (debugInfo.methodUsed || "none yet"),
      "Last error: " + (debugInfo.lastError || "none"),
      "Currently polling: " + (streaming ? "yes" : "no")
    ];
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

      step(errors, "stream-store", function () {
        StreamStore = findStreamStore();
        if (!StreamStore) throw new Error("no viewer-list store found yet — /seestreamdebug will still load");
      });

      step(errors, "events", function () {
        FluxDispatcher.subscribe("VOICE_STATE_UPDATES", onVoiceStateUpdates);
      });

      step(errors, "command-see", function () {
        unregisterSee = commands.registerCommand({
          name: "seestream",
          displayName: "seestream",
          description: "Show who is watching your current stream",
          displayDescription: "Show who is watching your current stream",
          options: [],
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
          description: "Show which internal module Stream Viewers is using (for troubleshooting)",
          displayDescription: "Show which internal module Stream Viewers is using (for troubleshooting)",
          options: [],
          applicationId: "-1",
          inputType: 1,
          type: 1,
          execute: executeDebug
        });
      });

      // If you're already streaming when the plugin loads, start watching right away
      step(errors, "resume", function () {
        const vs = myVoiceState();
        if (vs && vs.channelId && vs.selfStream) startPolling();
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
