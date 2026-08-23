// Positive-control-verified regression tests for the two P0 defects:
//  1. document.hidden must not silently close/refuse-reconnect the EventSource
//  2. the last received SSE event id must ride the URL of the next EventSource
//
// No test framework added — Node 22's built-in node:test + node:assert +
// mock.timers cover this in a few dozen lines (ponytail: stdlib first).
//
// Run against the BUILT package (dist/index.mjs), not src, so this proves
// what actually ships, not what tsc merely type-checks.
//
// Run: node --test test/p0-fixes.test.mjs

import { test } from "node:test";
import assert from "node:assert/strict";

// ---- fakes, installed BEFORE importing the module under test -------------

class FakeDocument extends EventTarget {
  hidden = false;
}

class FakeEventSource extends EventTarget {
  static instances = [];
  constructor(url, opts) {
    super();
    this.url = String(url);
    this.opts = opts;
    this.closed = false;
    this.onerror = null;
    FakeEventSource.instances.push(this);
  }
  close() {
    this.closed = true;
  }
  // test helper: fire a named SSE event with an optional SSE `id:` field
  emit(type, data, lastEventId) {
    const evt = new MessageEvent(type, { data: JSON.stringify(data) });
    // MessageEvent's lastEventId is read-only from the constructor in real
    // browsers; Node's MessageEvent supports it as a constructor option.
    Object.defineProperty(evt, "lastEventId", { value: lastEventId ?? "", configurable: true });
    this.dispatchEvent(evt);
  }
  triggerError() {
    if (this.onerror) this.onerror(new Event("error"));
  }
}

// One persistent `document`, created before the module is ever imported.
// connection-manager.ts registers its "visibilitychange" listener ONCE at
// module load, on whichever `document` object is global at that moment — if
// a test swapped in a fresh FakeDocument per test, that new object would never
// receive the listener the module attached to the original one, and a
// dispatched event would silently go nowhere (making the test pass whether or
// not the fix is present). Real pages only ever have one `document` too.
global.document = new FakeDocument();

function installFakes() {
  FakeEventSource.instances = [];
  global.document.hidden = false;
  global.EventSource = FakeEventSource;
  global.window = { location: { origin: "https://app.test" } };
  global.fetch = async () => ({
    ok: true,
    status: 200,
    json: async () => ({ ticket: "tkt_abc" }),
  });
  // Deliberately no BroadcastChannel global -> TabLeaderCoordinator falls
  // back to role "solo" (see src/tab-leader.ts start()).
  delete global.BroadcastChannel;
}

installFakes();
const mod = await import("../dist/index.mjs");
const { subscribeSSE } = mod;

async function flushMicrotasks(n = 5) {
  for (let i = 0; i < n; i++) await Promise.resolve();
}

// Real timers, tiny backoff — Node's experimental mock.timers API showed
// cross-test pollution here (a prior test's real pending timers interacting
// with a later test's faked setTimeout), so real small delays are both
// simpler and more reliable than fighting that.
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ---- Defect 1: hidden tab must not go deaf ---------------------------------

test("DEFECT 1: connection stays open across document.hidden=true (default keepAliveWhenHidden)", async () => {
  installFakes();
  const unsub = subscribeSSE(["orders-t1"], { ping: () => {} }, { channelKey: "t1" });
  await flushMicrotasks();

  assert.equal(FakeEventSource.instances.length, 1, "should have opened one EventSource");
  const es = FakeEventSource.instances[0];
  assert.equal(es.closed, false);

  // Tab goes to background.
  global.document.hidden = true;
  global.document.dispatchEvent(new Event("visibilitychange"));

  assert.equal(es.closed, false, "EventSource must NOT be closed on hidden by default");
  assert.equal(FakeEventSource.instances.length, 1, "no new connection should be forced either");

  unsub();
});

test("DEFECT 1 (reconnect path): a dropped connection still reconnects while hidden", async () => {
  installFakes();
  const unsub = subscribeSSE(["orders-t2"], { ping: () => {} }, { channelKey: "t2", baseBackoffMs: 20, jitterFactor: 0 });
  await flushMicrotasks();
  const es1 = FakeEventSource.instances[0];

  global.document.hidden = true;
  es1.triggerError(); // simulates the network dropping while backgrounded

  await sleep(80);

  assert.equal(FakeEventSource.instances.length, 2, "must reconnect even though document.hidden is true");
  unsub();
});

// ---- Defect 2: Last-Event-ID must be carried into the retry ----------------

test("DEFECT 2: last received event id is carried into the next EventSource URL on reconnect", async () => {
  installFakes();
  const unsub = subscribeSSE(["orders-t3"], { invalidate: () => {} }, { channelKey: "t3", baseBackoffMs: 20, jitterFactor: 0 });
  await flushMicrotasks();

  const es1 = FakeEventSource.instances[0];
  es1.emit("invalidate", { resource: "orders" }, "evt-42");

  es1.triggerError(); // connection drops after receiving evt-42
  await sleep(80);

  assert.equal(FakeEventSource.instances.length, 2, "should have reconnected");
  const es2 = FakeEventSource.instances[1];
  const url = new URL(es2.url);
  assert.equal(url.searchParams.get("last_event_id"), "evt-42", "reconnect URL must carry the last seen event id");
  unsub();
});

test("DEFECT 2: lastEventIdParam is configurable to match a server's actual param name", async () => {
  installFakes();
  const unsub = subscribeSSE(
    ["orders-t4"],
    { invalidate: () => {} },
    { channelKey: "t4", baseBackoffMs: 20, jitterFactor: 0, lastEventIdParam: "cursor" },
  );
  await flushMicrotasks();
  const es1 = FakeEventSource.instances[0];
  es1.emit("invalidate", { resource: "orders" }, "evt-99");
  es1.triggerError();
  await sleep(80);

  const es2 = FakeEventSource.instances[1];
  const url = new URL(es2.url);
  assert.equal(url.searchParams.get("cursor"), "evt-99");
  assert.equal(url.searchParams.get("last_event_id"), null);
  unsub();
});
