// Positive control: a stale/superseded EventSource's onerror must NOT poison
// a live connection that has since moved on to a new EventSource.
// Run: node test.stale-onerror.mjs <module.mjs>
const mod = process.argv[2];
let built = 0; const live = [];
class FakeES {
  constructor(url) {
    built++; this.url = url; this.readyState = 1; this.ls = {};
    live.push(this);
    setTimeout(() => this.ls['connected']?.forEach(f => f({
      data: JSON.stringify({ connection_id: 'c' + built }), lastEventId: '1',
    })), 0);
  }
  addEventListener(t, f) { (this.ls[t] ||= []).push(f); }
  removeEventListener() {}
  close() { this.readyState = 2; }
}
globalThis.EventSource = FakeES;
globalThis.BroadcastChannel = class { constructor(n) { this.name = n; } postMessage() {} addEventListener() {} removeEventListener() {} close() {} };
globalThis.document = { addEventListener() {}, removeEventListener() {}, visibilityState: 'visible' };
globalThis.window = globalThis;
globalThis.location = { origin: 'https://x.test' };
globalThis.fetch = async () => ({ ok: true, status: 200, json: async () => ({ data: { ticket: 'tkt' } }) });
globalThis.addEventListener = () => {}; globalThis.removeEventListener = () => {};

const { subscribeSSE, getSSEStatus } = await import(mod);
const topics = ['orders-stale-test'];
subscribeSSE(topics, {}, {
  channelKey: 'pc-stale-test', ticketEndpoint: '/api/sse/ticket', streamEndpoint: '/api/v1/events/stream',
  baseBackoffMs: 10, jitterFactor: 0, maxBackoffMs: 20,
});

// Wait for es1 to connect.
await new Promise(r => setTimeout(r, 50));
if (built !== 1) { console.error(`FAIL setup: expected 1 EventSource before reconnect, got ${built}`); process.exit(1); }
const es1 = live[0];
if (getSSEStatus(topics) !== 'connected') { console.error(`FAIL setup: expected connected, got ${getSSEStatus(topics)}`); process.exit(1); }

// Real error on es1 -> triggers scheduleReconnect (~10ms) -> es2 built and connects.
es1.onerror();
await new Promise(r => setTimeout(r, 80));
if (built !== 2) { console.error(`FAIL setup: expected reconnect to build es2, got built=${built}`); process.exit(1); }
if (getSSEStatus(topics) !== 'connected') { console.error(`FAIL setup: expected reconnected to 'connected', got ${getSSEStatus(topics)}`); process.exit(1); }

// Stale es1 fires onerror again (late network event after it was already
// superseded). This must be a no-op — the live connection (es2) must be
// unaffected.
es1.onerror();
await new Promise(r => setTimeout(r, 10));
const status = getSSEStatus(topics);
console.log(`Status after stale es1.onerror() fired post-supersession: ${status}`);
if (status !== 'connected') {
  console.error(`FAIL: stale onerror poisoned the live connection's status (got '${status}', expected 'connected')`);
  process.exit(1);
}
console.log('PASS');
process.exit(0);
