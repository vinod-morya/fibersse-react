// Positive control: one subscribeSSE() must produce exactly ONE EventSource.
// Run: node dup-open.test.mjs <module.mjs>
const mod = process.argv[2];
let built = 0; const live = [];
class FakeES {
  constructor(url){ built++; this.url=url; this.readyState=1; this.ls={}; live.push(this);
    setTimeout(()=>this.ls['connected']?.forEach(f=>f({data:JSON.stringify({connection_id:'c'+built}),lastEventId:'1'})),0); }
  addEventListener(t,f){ (this.ls[t] ||= []).push(f); }
  removeEventListener(){} close(){ this.readyState=2; }
}
globalThis.EventSource = FakeES;
globalThis.BroadcastChannel = class { constructor(n){this.name=n;} postMessage(){} addEventListener(){} removeEventListener(){} close(){} };
globalThis.document = { addEventListener(){}, removeEventListener(){}, visibilityState:'visible' };
globalThis.window = globalThis;
globalThis.location = { origin:'https://x.test' };
globalThis.fetch = async () => ({ ok:true, status:200, json: async()=>({data:{ticket:'tkt'}}) });
globalThis.addEventListener = ()=>{}; globalThis.removeEventListener = ()=>{};

const { subscribeSSE } = await import(mod);
subscribeSSE(['orders','dashboard'], {}, {
  channelKey:'pc-creator', ticketEndpoint:'/api/sse/ticket', streamEndpoint:'/api/v1/events/stream',
});
await new Promise(r=>setTimeout(r,300));
console.log(`EventSources built for ONE subscribeSSE call: ${built}`);
if (built !== 1) { console.error(`FAIL: expected 1 EventSource, got ${built} (${built-1} orphaned, unclosable, still open on the server)`); process.exit(1); }
console.log('PASS');
process.exit(0);
