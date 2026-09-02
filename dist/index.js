"use strict";
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  CircuitBreaker: () => CircuitBreaker,
  TabLeaderCoordinator: () => TabLeaderCoordinator,
  getMetrics: () => getMetrics,
  getSSEStatus: () => getSSEStatus,
  getTabRole: () => getTabRole,
  onSSEStatusChange: () => onSSEStatusChange,
  subscribeSSE: () => subscribeSSE,
  useSSE: () => useSSE,
  useSSEInvalidation: () => useSSEInvalidation
});
module.exports = __toCommonJS(index_exports);

// src/use-sse.ts
var import_react = require("react");

// src/tab-leader.ts
var DEFAULT_HEARTBEAT_MS = 2e3;
var DEFAULT_LEADER_TIMEOUT_MS = 5e3;
var DEFAULT_CLAIM_DELAY_MS = 200;
var TabLeaderCoordinator = class {
  constructor(channelKey, callbacks, config = {}) {
    this.channel = null;
    this.role = "solo";
    this.heartbeatTimer = null;
    this.leaderTimeoutTimer = null;
    this.closed = false;
    // Pending-claim guard: true between claimLeadership() and the first
    // confirmation tick. Prevents onBecomeLeader() from firing twice if
    // two tabs race and we receive our own claim-leadership echo.
    this.claimPending = false;
    this.channelKey = channelKey;
    this.callbacks = callbacks;
    this.cfg = {
      heartbeatIntervalMs: config.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_MS,
      leaderTimeoutMs: config.leaderTimeoutMs ?? DEFAULT_LEADER_TIMEOUT_MS,
      claimDelayMs: config.claimDelayMs ?? DEFAULT_CLAIM_DELAY_MS,
      onRoleChange: config.onRoleChange ?? (() => void 0)
    };
  }
  /**
   * Start coordination. Returns the initial role.
   * If BroadcastChannel is unavailable, always returns "solo".
   */
  start() {
    try {
      if (typeof BroadcastChannel === "undefined") throw new Error("unavailable");
      this.channel = new BroadcastChannel(`fibersse:${this.channelKey}`);
    } catch {
      this.role = "solo";
      return "solo";
    }
    this.channel.onmessage = (e) => this.handleMessage(e.data);
    this.claimLeadership();
    return this.role;
  }
  getRole() {
    return this.role;
  }
  /** Leader calls this to relay a parsed SSE event to all follower tabs. */
  relayEvent(type, data) {
    this.broadcast({ type: "sse-event", channelKey: this.channelKey, payload: { type, data } });
  }
  /** Leader calls this when its SSE connection is established. */
  relayConnected(data) {
    this.broadcast({ type: "sse-connected", channelKey: this.channelKey, payload: data });
  }
  /** Leader calls this when its SSE connection drops. */
  relayDisconnected() {
    this.broadcast({ type: "sse-disconnected", channelKey: this.channelKey });
  }
  close() {
    if (this.closed) return;
    this.closed = true;
    this.clearTimers();
    if (this.role === "leader") {
      this.broadcast({ type: "leader-resign", channelKey: this.channelKey });
    }
    this.channel?.close();
    this.channel = null;
  }
  // ── Private ────────────────────────────────────────────────────────────────
  claimLeadership() {
    this.role = "leader";
    this.claimPending = true;
    this.broadcast({ type: "claim-leadership", channelKey: this.channelKey });
    this.startHeartbeat();
    Promise.resolve().then(() => {
      if (!this.closed && this.role === "leader") {
        this.claimPending = false;
        this.cfg.onRoleChange("leader");
        this.callbacks.onBecomeLeader();
      }
    });
  }
  becomeFollower() {
    if (this.role === "leader") {
      this.clearTimers();
    }
    this.claimPending = false;
    this.role = "follower";
    this.resetLeaderTimeout();
    this.cfg.onRoleChange("follower");
    this.callbacks.onBecomeFollower();
  }
  handleMessage(msg) {
    if (msg.channelKey !== this.channelKey) return;
    switch (msg.type) {
      case "claim-leadership":
        if (this.role === "leader" || this.claimPending) {
          this.clearTimers();
          this.claimPending = false;
          this.role = "follower";
          this.cfg.onRoleChange("follower");
          this.callbacks.onBecomeFollower();
        }
        this.resetLeaderTimeout();
        break;
      case "leader-heartbeat":
        if (this.role === "follower") {
          this.resetLeaderTimeout();
        }
        break;
      case "leader-resign":
        this.clearLeaderTimeout();
        setTimeout(
          () => {
            if (!this.closed) this.claimLeadership();
          },
          Math.random() * this.cfg.claimDelayMs
        );
        break;
      case "sse-event": {
        if (this.role === "follower") {
          const { type, data } = msg.payload;
          this.callbacks.onRelayedEvent(type, data);
        }
        break;
      }
      case "sse-connected":
        if (this.role === "follower") {
          this.callbacks.onRelayedConnected(msg.payload);
        }
        break;
      case "sse-disconnected":
        if (this.role === "follower") {
          this.callbacks.onRelayedDisconnected();
        }
        break;
    }
  }
  startHeartbeat() {
    this.heartbeatTimer = setInterval(() => {
      if (!this.closed && this.role === "leader") {
        this.broadcast({ type: "leader-heartbeat", channelKey: this.channelKey });
      }
    }, this.cfg.heartbeatIntervalMs);
  }
  resetLeaderTimeout() {
    this.clearLeaderTimeout();
    this.leaderTimeoutTimer = setTimeout(() => {
      if (!this.closed && this.role === "follower") {
        this.claimLeadership();
      }
    }, this.cfg.leaderTimeoutMs);
  }
  clearLeaderTimeout() {
    if (this.leaderTimeoutTimer) {
      clearTimeout(this.leaderTimeoutTimer);
      this.leaderTimeoutTimer = null;
    }
  }
  clearTimers() {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.clearLeaderTimeout();
  }
  broadcast(msg) {
    try {
      this.channel?.postMessage(msg);
    } catch {
    }
  }
};

// src/circuit-breaker.ts
function pruneWindow(w) {
  const cutoff = Date.now() - w.windowMs;
  w.timestamps = w.timestamps.filter((t) => t >= cutoff);
}
var CircuitBreaker = class {
  constructor(config = {}) {
    this.state = "CLOSED";
    this.consecutiveAuthFailures = 0;
    this.openedAt = null;
    this.cfg = {
      authFailureThreshold: config.authFailureThreshold ?? 3,
      connectionFailureThreshold: config.connectionFailureThreshold ?? 5,
      windowMs: config.windowMs ?? 6e4,
      resetTimeoutMs: config.resetTimeoutMs ?? 6e4,
      onStateChange: config.onStateChange ?? (() => void 0)
    };
    this.connectionWindow = { timestamps: [], windowMs: this.cfg.windowMs };
  }
  /** Returns true if the caller is allowed to attempt a connection. */
  canAttempt() {
    if (this.state === "CLOSED") return true;
    if (this.state === "HALF_OPEN") return true;
    if (this.openedAt !== null && Date.now() - this.openedAt >= this.cfg.resetTimeoutMs) {
      this.transition("HALF_OPEN", "reset timeout elapsed");
      return true;
    }
    return false;
  }
  /** Call when a connection (or ticket fetch) succeeds. */
  recordSuccess() {
    this.consecutiveAuthFailures = 0;
    this.connectionWindow.timestamps = [];
    this.openedAt = null;
    if (this.state !== "CLOSED") {
      this.transition("CLOSED", "connection succeeded");
    }
  }
  /**
   * Call when a ticket fetch returns a 4xx (auth failure).
   * These should not be retried exponentially — open immediately at threshold.
   */
  recordAuthFailure() {
    this.consecutiveAuthFailures++;
    if (this.state === "CLOSED" && this.consecutiveAuthFailures >= this.cfg.authFailureThreshold) {
      this.open("auth failure threshold reached");
    } else if (this.state === "HALF_OPEN") {
      this.open("probe failed (auth)");
    }
  }
  /**
   * Call when a connection attempt fails for non-auth reasons
   * (network error, 5xx, EventSource error).
   */
  recordConnectionFailure() {
    this.consecutiveAuthFailures = 0;
    pruneWindow(this.connectionWindow);
    this.connectionWindow.timestamps.push(Date.now());
    if (this.state === "CLOSED" && this.connectionWindow.timestamps.length >= this.cfg.connectionFailureThreshold) {
      this.open("connection failure threshold reached");
    } else if (this.state === "HALF_OPEN") {
      this.open("probe failed (connection)");
    }
  }
  getState() {
    return this.state;
  }
  /** How many ms until the circuit moves to HALF_OPEN (or 0 if already open/ready). */
  msUntilProbe() {
    if (this.state !== "OPEN" || this.openedAt === null) return 0;
    const elapsed = Date.now() - this.openedAt;
    return Math.max(0, this.cfg.resetTimeoutMs - elapsed);
  }
  open(reason) {
    this.openedAt = Date.now();
    this.transition("OPEN", reason);
  }
  transition(next, reason) {
    if (this.state === next) return;
    this.state = next;
    this.cfg.onStateChange(next, reason);
  }
};

// src/connection-manager.ts
var connections = /* @__PURE__ */ new Map();
var statusListeners = /* @__PURE__ */ new Set();
var subscriberIdCounter = 0;
function notifyStatus() {
  for (const l of statusListeners) {
    try {
      l();
    } catch {
    }
  }
}
function subscribeSSE(topics, handlers, config) {
  const streamEndpoint = config.streamEndpoint ?? "/api/v1/events/stream";
  const ticketEndpoint = config.ticketEndpoint ?? "/api/sse/ticket";
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  const id = `sub_${++subscriberIdCounter}`;
  let conn = connections.get(key);
  if (!conn) {
    conn = createConnection(key, topics, ticketEndpoint, streamEndpoint, config);
    connections.set(key, conn);
  }
  conn.subscribers.set(id, { id, handlers });
  if (conn.eventSource && conn.status === "connected") {
    registerHandlersOnSource(conn.eventSource, conn, id);
  } else if (conn.subscribers.size === 1 && !conn.eventSource) {
    openConnection(conn);
  }
  return () => {
    const c = connections.get(key);
    if (!c) return;
    c.subscribers.delete(id);
    if (c.subscribers.size === 0) {
      const gracePeriodMs = c.cfg.gracePeriodMs;
      setTimeout(() => {
        const check = connections.get(key);
        if (check && check.subscribers.size === 0) {
          closeConnection(check);
          check.coordinator.close();
          connections.delete(key);
          notifyStatus();
        }
      }, gracePeriodMs);
    }
  };
}
function getSSEStatus(topics, streamEndpoint = "/api/v1/events/stream") {
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  return connections.get(key)?.status ?? "disconnected";
}
function onSSEStatusChange(listener) {
  statusListeners.add(listener);
  return () => statusListeners.delete(listener);
}
function getTabRole(topics, streamEndpoint = "/api/v1/events/stream") {
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  return connections.get(key)?.coordinator.getRole() ?? "solo";
}
function getMetrics(topics, streamEndpoint = "/api/v1/events/stream") {
  const key = `${streamEndpoint}:${[...topics].sort().join(",")}`;
  const conn = connections.get(key);
  if (!conn) {
    return {
      connectedAt: null,
      connectionId: null,
      reconnectAttempts: 0,
      messagesReceived: 0,
      tabRole: "solo",
      circuitState: "CLOSED"
    };
  }
  return {
    connectedAt: conn.connectedAt,
    connectionId: conn.connectionId,
    reconnectAttempts: conn.reconnectAttempt,
    messagesReceived: conn.messagesReceived,
    tabRole: conn.coordinator.getRole(),
    circuitState: conn.breaker.getState()
  };
}
function createConnection(key, topics, ticketEndpoint, streamEndpoint, userCfg) {
  const cfg = {
    channelKey: userCfg.channelKey,
    ticketEndpoint,
    streamEndpoint,
    ticketTimeoutMs: userCfg.ticketTimeoutMs ?? 5e3,
    maxReconnectAttempts: userCfg.maxReconnectAttempts ?? 8,
    baseBackoffMs: userCfg.baseBackoffMs ?? 3e3,
    maxBackoffMs: userCfg.maxBackoffMs ?? 6e4,
    jitterFactor: userCfg.jitterFactor ?? 0.3,
    gracePeriodMs: userCfg.gracePeriodMs ?? 5e3,
    onAuthFailure: userCfg.onAuthFailure ?? (() => void 0),
    onConnect: userCfg.onConnect ?? (() => void 0),
    tabLeaderConfig: userCfg.tabLeaderConfig ?? {},
    circuitBreakerConfig: userCfg.circuitBreakerConfig ?? {},
    debug: userCfg.debug ?? false,
    keepAliveWhenHidden: userCfg.keepAliveWhenHidden ?? true,
    lastEventIdParam: userCfg.lastEventIdParam ?? "last_event_id"
  };
  const breaker = new CircuitBreaker({
    ...cfg.circuitBreakerConfig,
    onStateChange: (state, reason) => {
      if (cfg.debug) console.debug(`[fibersse] circuit ${state}: ${reason}`);
    }
  });
  const conn = {
    key,
    eventSource: null,
    opening: false,
    subscribers: /* @__PURE__ */ new Map(),
    status: "disconnected",
    connectionId: null,
    connectedAt: null,
    reconnectAttempt: 0,
    reconnectTimeout: null,
    ticketEndpoint,
    streamEndpoint,
    topics,
    lastEventId: null,
    coordinator: null,
    // assigned below
    breaker,
    messagesReceived: 0,
    cfg
  };
  const coordinator = new TabLeaderCoordinator(
    cfg.channelKey,
    {
      onBecomeLeader: () => {
        if (cfg.debug) console.debug("[fibersse] became leader");
        conn.reconnectAttempt = 0;
        openConnection(conn);
      },
      onBecomeFollower: () => {
        if (cfg.debug) console.debug("[fibersse] became follower");
        closeConnection(conn);
        conn.status = "connecting";
        notifyStatus();
      },
      onRelayedEvent: (type, data) => {
        for (const sub of conn.subscribers.values()) {
          try {
            sub.handlers[type]?.(data);
          } catch {
          }
        }
        conn.messagesReceived++;
      },
      onRelayedConnected: (data) => {
        conn.status = "connected";
        try {
          const d = data;
          conn.connectionId = d.connection_id ?? null;
          conn.connectedAt = Date.now();
          cfg.onConnect(d);
        } catch {
        }
        notifyStatus();
      },
      onRelayedDisconnected: () => {
        conn.status = "disconnected";
        conn.connectionId = null;
        conn.connectedAt = null;
        notifyStatus();
      }
    },
    cfg.tabLeaderConfig
  );
  conn.coordinator = coordinator;
  const role = coordinator.start();
  if (cfg.debug) console.debug(`[fibersse] initial role: ${role}`);
  return conn;
}
async function openConnection(conn) {
  const { cfg } = conn;
  const role = conn.coordinator.getRole();
  if (role === "follower") return;
  if (conn.opening) return;
  conn.opening = true;
  if (!conn.breaker.canAttempt()) {
    conn.status = "blocked";
    notifyStatus();
    if (cfg.debug) {
      console.debug(`[fibersse] circuit OPEN, blocked for ${conn.breaker.msUntilProbe()}ms`);
    }
    const wait = conn.breaker.msUntilProbe() + 100;
    conn.reconnectTimeout = setTimeout(() => openConnection(conn), wait);
    conn.opening = false;
    return;
  }
  conn.status = "connecting";
  notifyStatus();
  try {
    const abort = new AbortController();
    const timeoutId = setTimeout(() => abort.abort(), cfg.ticketTimeoutMs);
    let ticketRes;
    try {
      ticketRes = await fetch(cfg.ticketEndpoint, {
        method: "POST",
        credentials: "include",
        signal: abort.signal
      });
    } finally {
      clearTimeout(timeoutId);
    }
    if (ticketRes.status === 401 || ticketRes.status === 403) {
      conn.breaker.recordAuthFailure();
      cfg.onAuthFailure();
      conn.status = "error";
      notifyStatus();
      scheduleReconnect(conn);
      return;
    }
    if (!ticketRes.ok) {
      conn.breaker.recordConnectionFailure();
      conn.status = "error";
      notifyStatus();
      scheduleReconnect(conn);
      return;
    }
    const ticketData = await ticketRes.json();
    const ticket = ticketData?.data?.ticket ?? ticketData?.ticket;
    if (!ticket || typeof ticket !== "string") {
      conn.breaker.recordConnectionFailure();
      conn.status = "error";
      notifyStatus();
      scheduleReconnect(conn);
      return;
    }
    const base = typeof window !== "undefined" ? window.location.origin : "";
    const sseUrl = new URL(cfg.streamEndpoint, base);
    sseUrl.searchParams.set("ticket", ticket);
    sseUrl.searchParams.set("topics", conn.topics.join(","));
    if (conn.lastEventId) {
      sseUrl.searchParams.set(cfg.lastEventIdParam, conn.lastEventId);
    }
    const es = new EventSource(sseUrl.toString(), { withCredentials: true });
    conn.eventSource = es;
    es.addEventListener("connected", (e) => {
      conn.status = "connected";
      conn.reconnectAttempt = 0;
      conn.breaker.recordSuccess();
      const msgId = e.lastEventId;
      if (msgId) conn.lastEventId = msgId;
      try {
        const data = JSON.parse(e.data);
        conn.connectionId = data.connection_id ?? null;
        conn.connectedAt = Date.now();
        cfg.onConnect(data);
        conn.coordinator.relayConnected(data);
      } catch {
      }
      notifyStatus();
    });
    es.addEventListener("server-shutdown", () => {
      conn.coordinator.relayDisconnected();
      closeConnection(conn);
      if (conn.subscribers.size > 0) scheduleReconnect(conn);
    });
    registerAllHandlers(es, conn);
    es.onerror = () => {
      if (conn.eventSource !== es) return;
      conn.status = "error";
      conn.connectionId = null;
      conn.connectedAt = null;
      es.close();
      conn.eventSource = null;
      conn.coordinator.relayDisconnected();
      conn.breaker.recordConnectionFailure();
      notifyStatus();
      if (conn.subscribers.size > 0) scheduleReconnect(conn);
    };
  } catch (err) {
    conn.breaker.recordConnectionFailure();
    conn.status = "error";
    notifyStatus();
    if (conn.subscribers.size > 0) scheduleReconnect(conn);
    if (cfg.debug) console.debug("[fibersse] openConnection error:", err);
  } finally {
    conn.opening = false;
  }
}
function closeConnection(conn) {
  if (conn.reconnectTimeout) {
    clearTimeout(conn.reconnectTimeout);
    conn.reconnectTimeout = null;
  }
  if (conn.eventSource) {
    conn.eventSource.close();
    conn.eventSource = null;
  }
  conn.status = "disconnected";
  conn.connectionId = null;
  conn.connectedAt = null;
}
function scheduleReconnect(conn) {
  const { cfg } = conn;
  if (conn.reconnectAttempt >= cfg.maxReconnectAttempts) return;
  if (!cfg.keepAliveWhenHidden && typeof document !== "undefined" && document.hidden) return;
  if (conn.coordinator.getRole() === "follower") return;
  const base = Math.min(
    cfg.baseBackoffMs * Math.pow(2, conn.reconnectAttempt),
    cfg.maxBackoffMs
  );
  const jitter = Math.random() * base * cfg.jitterFactor;
  conn.reconnectAttempt++;
  conn.reconnectTimeout = setTimeout(() => {
    if (conn.subscribers.size > 0) openConnection(conn);
  }, base + jitter);
}
var registeredTypesMap = /* @__PURE__ */ new WeakMap();
function registerAllHandlers(es, conn) {
  if (!registeredTypesMap.has(es)) registeredTypesMap.set(es, /* @__PURE__ */ new Set());
  const registered = registeredTypesMap.get(es);
  for (const sub of conn.subscribers.values()) {
    for (const eventType of Object.keys(sub.handlers)) {
      if (registered.has(eventType)) continue;
      registered.add(eventType);
      attachEventListener(es, conn, eventType);
    }
  }
}
function registerHandlersOnSource(es, conn, subscriberId) {
  if (!registeredTypesMap.has(es)) registeredTypesMap.set(es, /* @__PURE__ */ new Set());
  const registered = registeredTypesMap.get(es);
  const sub = conn.subscribers.get(subscriberId);
  if (!sub) return;
  for (const eventType of Object.keys(sub.handlers)) {
    if (registered.has(eventType)) continue;
    registered.add(eventType);
    attachEventListener(es, conn, eventType);
  }
}
function attachEventListener(es, conn, eventType) {
  es.addEventListener(eventType, (e) => {
    let data;
    try {
      data = JSON.parse(e.data);
    } catch {
      return;
    }
    const msgId = e.lastEventId;
    if (msgId) conn.lastEventId = msgId;
    conn.messagesReceived++;
    for (const sub of conn.subscribers.values()) {
      try {
        sub.handlers[eventType]?.(data);
      } catch {
      }
    }
    conn.coordinator.relayEvent(eventType, data);
  });
}
if (typeof document !== "undefined") {
  document.addEventListener("visibilitychange", () => {
    if (document.hidden) {
      for (const conn of connections.values()) {
        const role = conn.coordinator.getRole();
        if ((role === "leader" || role === "solo") && !conn.cfg.keepAliveWhenHidden) {
          closeConnection(conn);
          notifyStatus();
        }
      }
    } else {
      for (const conn of connections.values()) {
        const role = conn.coordinator.getRole();
        if ((role === "leader" || role === "solo") && conn.subscribers.size > 0 && !conn.eventSource) {
          conn.reconnectAttempt = 0;
          openConnection(conn);
        }
      }
    }
  });
}

// src/use-sse.ts
function useSSE(config) {
  const {
    channelKey,
    topics,
    onEvent,
    onConnect,
    onAuthFailure,
    enabled = true,
    ticketEndpoint = "/api/sse/ticket",
    streamEndpoint = "/api/v1/events/stream",
    connectionConfig,
    debug
  } = config;
  const topicKey = [...topics].sort().join(",");
  const onEventRef = (0, import_react.useRef)(onEvent);
  onEventRef.current = onEvent;
  const onConnectRef = (0, import_react.useRef)(onConnect);
  onConnectRef.current = onConnect;
  const onAuthFailureRef = (0, import_react.useRef)(onAuthFailure);
  onAuthFailureRef.current = onAuthFailure;
  const unsubRef = (0, import_react.useRef)(null);
  const status = (0, import_react.useSyncExternalStore)(
    onSSEStatusChange,
    () => getSSEStatus(topics, streamEndpoint),
    () => "disconnected"
  );
  const tabRole = (0, import_react.useSyncExternalStore)(
    onSSEStatusChange,
    () => getTabRole(topics, streamEndpoint),
    () => "solo"
  );
  (0, import_react.useEffect)(() => {
    if (!enabled) return;
    const proxyHandlers = {};
    const currentHandlers = onEventRef.current ?? {};
    for (const key of Object.keys(currentHandlers)) {
      proxyHandlers[key] = (data) => onEventRef.current?.[key]?.(data);
    }
    const managerConfig = {
      channelKey,
      ticketEndpoint,
      streamEndpoint,
      debug,
      onAuthFailure: () => onAuthFailureRef.current?.(),
      onConnect: (evt) => onConnectRef.current?.(evt),
      ...connectionConfig
    };
    unsubRef.current = subscribeSSE(topics, proxyHandlers, managerConfig);
    return () => {
      unsubRef.current?.();
      unsubRef.current = null;
    };
  }, [enabled, topicKey, ticketEndpoint, streamEndpoint, channelKey]);
  const metrics = getMetrics(topics, streamEndpoint);
  const disconnect = (0, import_react.useCallback)(() => {
    unsubRef.current?.();
    unsubRef.current = null;
  }, []);
  const reconnect = (0, import_react.useCallback)(() => {
    disconnect();
    if (!enabled) return;
    const currentHandlers = onEventRef.current ?? {};
    const proxyHandlers = {};
    for (const key of Object.keys(currentHandlers)) {
      proxyHandlers[key] = (data) => onEventRef.current?.[key]?.(data);
    }
    const managerConfig = {
      channelKey,
      ticketEndpoint,
      streamEndpoint,
      debug,
      onAuthFailure: () => onAuthFailureRef.current?.(),
      onConnect: (evt) => onConnectRef.current?.(evt),
      ...connectionConfig
    };
    unsubRef.current = subscribeSSE(topics, proxyHandlers, managerConfig);
  }, [enabled, topicKey, channelKey, ticketEndpoint, streamEndpoint, disconnect]);
  return {
    connected: status === "connected",
    status,
    tabRole,
    connectionId: metrics.connectionId,
    metrics,
    disconnect,
    reconnect
  };
}

// src/use-sse-invalidation.ts
var import_react2 = require("react");
function useSSEInvalidation(config) {
  const { onInvalidate, onBatch, onProgress, onComplete, onSignal, ...sseConfig } = config;
  const handleInvalidate = (0, import_react2.useCallback)(
    (data) => {
      if (!onInvalidate) return;
      const event = data;
      onInvalidate(event.resource, event.action, event.resource_id, event.hint);
    },
    [onInvalidate]
  );
  const handleBatch = (0, import_react2.useCallback)(
    (data) => {
      if (!onBatch && !onInvalidate) return;
      const events = data;
      if (!Array.isArray(events)) return;
      if (onBatch) {
        onBatch(events);
      } else if (onInvalidate) {
        for (const event of events) {
          onInvalidate(event.resource, event.action, event.resource_id, event.hint);
        }
      }
    },
    [onBatch, onInvalidate]
  );
  const handleProgress = (0, import_react2.useCallback)(
    (data) => {
      if (!onProgress) return;
      const event = data;
      const { resource_id, current, total, pct, ...hint } = event;
      onProgress(resource_id, current, total, pct, Object.keys(hint).length > 0 ? hint : void 0);
    },
    [onProgress]
  );
  const handleComplete = (0, import_react2.useCallback)(
    (data) => {
      if (!onComplete) return;
      const event = data;
      const { resource_id, status, ...hint } = event;
      onComplete(resource_id, status, Object.keys(hint).length > 0 ? hint : void 0);
    },
    [onComplete]
  );
  const handleSignal = (0, import_react2.useCallback)(
    (data) => {
      if (!onSignal) return;
      const event = data;
      onSignal(event?.signal ?? "refresh");
    },
    [onSignal]
  );
  return useSSE({
    ...sseConfig,
    onEvent: {
      invalidate: handleInvalidate,
      batch: handleBatch,
      progress: handleProgress,
      complete: handleComplete,
      signal: handleSignal
    }
  });
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  CircuitBreaker,
  TabLeaderCoordinator,
  getMetrics,
  getSSEStatus,
  getTabRole,
  onSSEStatusChange,
  subscribeSSE,
  useSSE,
  useSSEInvalidation
});
