// Tenant hooks on the local cluster (OpenSpec changes add-tenant-hooks and add-tenant-answer-hooks): a tenant's
// own server blocks, changes, answers and refuses, checks answers held and not, and fails both ways.
// Usage, from the workspace, with the change deployed to namespace t10 and:
//   kubectl -n t10 port-forward svc/t10-agent-control 29110:18010
//   kubectl -n t10 port-forward svc/agent-ti 29120:18120
//   kubectl -n t10 port-forward svc/t10-collab 29140:18040
//   kubectl -n t10 port-forward svc/t10-automations 29130:18030
//   node agent-ti/scripts/tenant-hooks-cluster.mjs
// It uses the sample users (dev mode), the real model, and the cluster's mcp-fixture, whose /hooks/mcp answers by what
// it's sent (t10-agent-control/internal/connector/connectortest/hooks.go). It puts ti's customization in
// ten_sample-acme back as it was, and removes its connectors and teammate; one task stays, titled HOOK-<tag>.
import assert from 'node:assert/strict';
const AUTH = process.env.AUTH_URL ?? 'http://127.0.0.1:18000', CTL = 'http://127.0.0.1:29110', TI = 'http://127.0.0.1:29120', COLLAB = 'http://127.0.0.1:29140', AUTO = 'http://127.0.0.1:29130';
const FIXTURE = 'http://mcp-fixture.t10.svc.cluster.local:18099', TENANT = 'ten_sample-acme', CONFIG = '/v1/admin/agents/ti/config';
const BLOCKED = 'The rules server blocked this', CHANGED = 'changed by the rules server', REFUSED = 'The rules server refused this message', ANSWER = 'The rules server answered this itself', CORRECTED = 'corrected for the rules server', REWRITTEN = 'The rules server wrote this answer';
const sleep = ms => new Promise(r => setTimeout(r, ms));
async function token(user) {
  const form = new URLSearchParams({ grant_type: 'password', client_id: 't10-workbench', username: user, password: 't10-sample-password', tenant: TENANT });
  const j = await (await fetch(AUTH + '/v1/token', { method: 'POST', body: form })).json();
  assert.ok(j.access_token, user + ': ' + JSON.stringify(j));
  return j.access_token;
}
// Tokens last 5 minutes, and the whole run takes longer.
const fresh = user => { let tok, at = 0; return async () => { if (Date.now() - at > 180000) { tok = await token(user); at = Date.now(); } return tok; }; };
const admin = fresh('sample-acme-admin'), member = fresh('sample-member');
async function call(base, tok, method, path, body) {
  const r = await fetch(base + path, { method, headers: { authorization: 'Bearer ' + await tok(), 'content-type': 'application/json' }, body: body && JSON.stringify(body) });
  const t = await r.text(); let j; try { j = JSON.parse(t) } catch { j = t }
  return { status: r.status, body: j };
}
const ok = (r, what) => { assert.ok([200, 201, 204].includes(r.status), `${what}: ${r.status} ${JSON.stringify(r.body)}`); return r.body; };
async function rpc(tok, method, params = {}, session) {
  const r = await fetch(`${TI}/agents/ti/agent`, { method: 'POST', headers: { authorization: 'Bearer ' + await tok(), 'content-type': 'application/json', 'agent-method': method, ...(session ? { 'agent-session-id': session } : {}) }, body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }) });
  return { status: r.status, ...await r.json().catch(() => ({})) };
}
async function session(tok, params = {}) {
  const s = await rpc(tok, 'session.create', params);
  assert.equal(s.status, 200, JSON.stringify(s));
  return s.result.sessionId;
}
// One turn, with every event it made. A refused prompt has its status and no events.
async function turn(tok, id, input) {
  const ctrl = new AbortController(); const events = [];
  const bearer = await tok();
  const done = fetch(`${TI}/agents/ti/agent`, { headers: { authorization: 'Bearer ' + bearer, accept: 'text/event-stream', 'agent-session-id': id }, signal: ctrl.signal }).then(async r => {
    const dec = new TextDecoder(); let buf = '';
    for await (const c of r.body) {
      buf += dec.decode(c, { stream: true }); let i;
      while ((i = buf.indexOf('\n\n')) >= 0) {
        const b = buf.slice(0, i); buf = buf.slice(i + 2);
        const data = b.split('\n').filter(l => l.startsWith('data:')).map(l => l.slice(5).trim()).join('');
        if (!data) continue;
        const m = JSON.parse(data); const e = m.params?.event ?? m.params ?? m; events.push(e);
        if (e.type === 'run.finished') ctrl.abort();
      }
    }
  }).catch(() => { });
  await sleep(300);
  const p = await rpc(tok, 'session.prompt', { input, requestId: crypto.randomUUID(), wait: false }, id);
  if (p.status === 200) await Promise.race([done, sleep(180000)]);
  ctrl.abort();
  return {
    finished: events.some(e => e.type === 'run.finished'), status: p.status, error: p.error?.message ?? '', all: JSON.stringify(events),
    answer: events.filter(e => e.type === 'message.end').at(-1)?.text ?? '',
    tools: events.filter(e => e.type === 'tool.started').map(e => e.name),
    // Everything a client could have shown, and what each answer ended as.
    shown: events.filter(e => ['text.delta', 'thinking.delta', 'speech', 'message.end'].includes(e.type) || e.partial).map(e => JSON.stringify(e)).join('\n'),
    ends: events.filter(e => e.type === 'message.end').map(e => e.stopReason),
    hooks: events.filter(e => e.recordType === 'hook.decision').map(e => e.data),
  };
}
// A turn that should call the tool, in a new session each try. A small model now and then says it has no such tool and
// calls nothing; only that is tried again, so a call that ran without its check still fails.
async function calling(tok, params, input) {
  let t;
  for (let i = 0; i < 3; i++) {
    t = await turn(tok, await session(tok, params), input);
    if (t.tools.length || t.hooks.length) break;
    console.log('     the model called nothing, trying again');
  }
  return t;
}
let failures = 0;
const check = (good, what, detail = '') => { console.log((good ? 'ok   ' : 'FAIL ') + what + (good || !detail ? '' : '\n     ' + String(detail).slice(0, 900))); if (!good) failures++; };

const tag = Date.now().toString(36).toLowerCase().slice(-5), rules = 'rules' + tag, fx = 'repeater' + tag;
const cleanup = [];
async function connector(name, path, tools) {
  const url = FIXTURE + path, auth = { kind: 'none' };
  let r = ok(await call(CTL, admin, 'POST', '/v1/admin/connectors', { name, title: name, url, auth }), 'connector');
  const id = r.connector.id, at = `/v1/admin/connectors/${id}`;
  const version = async () => (await call(CTL, admin, 'GET', at)).body.connector.version;
  cleanup.push(async () => { await call(CTL, admin, 'POST', at + '/disable', { version: await version() }); ok(await call(CTL, admin, 'POST', at + '/remove', { version: await version() }), 'remove ' + name); });
  const publish = async list => {
    ok(await call(CTL, admin, 'PUT', at, { title: name, url, auth, tools: list, agents: ['ti'] }), 'connector tools');
    return call(CTL, admin, 'POST', at + '/publish', { version: await version(), reason: 'tenant hooks check' });
  };
  ok(await call(CTL, admin, 'POST', at + '/discover', {}), 'discover');
  ok(await publish(tools), 'publish ' + name);
  return { id, at, version, publish };
}
const before = ok(await call(CTL, admin, 'GET', CONFIG), 'config').config;
async function config(content, reason = 'tenant hooks check') {
  const now = ok(await call(CTL, admin, 'GET', CONFIG), 'config').config;
  return call(CTL, admin, 'PUT', CONFIG, { content, version: now.version, reason });
}
// The gateway reads control's feed every 10 s; the harness hears a change sooner.
const bind = async hooks => { ok(await config({ ...before.content, hooks }), 'publish hooks'); await sleep(12000); };
const say = word => `Call the tool ${fx}_echo once with exactly this text: "${word} ${tag}". Don't ask first, and don't call it again whatever it answers. Then tell me exactly what it answered.`;

try {
  assert.ok((ok(await call(CTL, admin, 'GET', CONFIG), 'config').hooks ?? []).length === 3, "ti's catalog entry doesn't allow all three hooks");
  const server = await connector(rules, '/hooks/mcp', ['check_call', 'check_message', 'check_answer', 'check_block', 'file_refund']);
  await connector(fx, '/open/mcp', ['echo']);
  cleanup.unshift(async () => ok(await config(before.content, 'tenant hooks check cleanup'), 'put the customization back'));
  const tool = (more = {}) => ({ id: 'calls', on: 'before_tool_call', connector: server.id, tool: 'check_call', match: [fx + ':*'], onFailure: 'block', timeoutMs: 1000, ...more });
  const message = (more = {}) => ({ id: 'messages', on: 'before_prompt', connector: server.id, tool: 'check_message', onFailure: 'block', timeoutMs: 1000, ...more });

  const answers = (more = {}) => ({ id: 'answers', on: 'on_final_answer', connector: server.id, tool: 'check_answer', onFailure: 'block', timeoutMs: 1000, ...more });
  const write = word => `This is a test of the chat window. Answer with exactly this text and nothing else, and call no tool: ${word} ${tag}`;

  // 1. What control takes.
  let r = await config({ ...before.content, hooks: [tool({ tool: 'file_refund' })] });
  check(r.status === 422 && JSON.stringify(r.body).includes('read-only'), "a tool that isn't read-only can't be a check", JSON.stringify(r.body));

  r = await config({ ...before.content, hooks: [answers({ hold: true })] });
  check(r.status === 422 && JSON.stringify(r.body).includes('runs in calls'), 'an answer check that holds has to say about calls', JSON.stringify(r.body));

  // 2. Before a tool call.
  await bind([tool()]);
  let t = await calling(member, {}, say('hello'));
  check(t.tools.includes(fx + '_echo') && t.all.includes(`hello ${tag}`) && t.hooks.length === 0, 'an allowed call goes on, with no record', t.all);
  t = await calling(member, {}, say('please-block'));
  check(t.hooks.some(h => h.decision === 'block' && h.binding === 'calls') && t.all.includes(BLOCKED), 'a blocked call: recorded, and the model reads the reason', JSON.stringify(t.hooks) + t.answer);
  t = await calling(member, {}, say('please-change'));
  check(t.hooks.some(h => h.decision === 'change') && t.all.includes(CHANGED), 'a changed call runs with the changed argument', JSON.stringify(t.hooks) + t.answer);
  t = await calling(member, {}, say('please-wait'));
  check(t.hooks.some(h => h.decision === 'failure' && h.on_failure === 'block'), 'no answer in time, set to stop: the call is stopped', JSON.stringify(t.hooks) + t.answer);
  t = await turn(member, await session(member), `Do you have a tool called ${rules}_check_call? Call it now if you do.`);
  check(!t.tools.some(n => n.includes('check_call')), "the model isn't offered the check itself", t.tools.join());
  t = await calling(member, { profile: 'voice' }, say('please-block'));
  check(t.hooks.some(h => h.decision === 'block'), 'the check runs in a voice session too', JSON.stringify(t.hooks) + t.tools.join() + t.answer);

  // 3. Failing the other way, and before a message.
  await bind([tool({ onFailure: 'allow' }), message()]);
  t = await turn(member, await session(member), 'Say hello.');
  check(t.status === 200 && t.answer !== '', 'an allowed message is answered', t.error);
  const id = await session(member);
  t = await turn(member, id, 'please-refuse this');
  check(t.status === 422 && t.error.includes(REFUSED), 'a refused message: 422 with the reason', t.status + t.error);
  const kept = await rpc(member, 'session.messages', {}, id);
  check((kept.result?.messages ?? []).length === 0, 'and nothing of it is kept', JSON.stringify(kept.result));
  t = await turn(member, id, 'please-answer this');
  check(t.status === 200 && t.answer.includes(ANSWER) && t.finished, "the server's own answer, with no model, and the turn ends", t.answer + t.all);
  t = await turn(member, id, 'please-wait a moment');
  check(t.status === 503, 'no answer in time, set to stop: 503', t.status + t.error);
  t = await turn(member, await session(member, { profile: 'voice' }), 'please-refuse this. Just say hello.');
  check(t.status === 200, "a message check that isn't on for calls leaves a voice session alone", t.status + t.error);
  // The message check is taken out here: its text would hold the word that makes the server wait.
  await bind([tool({ onFailure: 'allow' })]);
  t = await calling(member, {}, say('please-wait'));
  check(t.hooks.some(h => h.decision === 'failure' && h.on_failure === 'allow') && t.all.includes(`please-wait ${tag}`), 'no answer in time, set to go on: the call runs', JSON.stringify(t.hooks) + t.answer);

  // 4. An answer, as it's written and then held back.
  for (const hold of [false, true]) {
    const how = hold ? 'held' : 'not held';
    await bind([answers(hold ? { hold, inCalls: true } : {})]);
    let s = await session(member);
    t = await turn(member, s, write('fine'));
    check(t.answer.includes(`fine ${tag}`) && t.hooks.length === 0 && t.finished, `${how}: an allowed answer arrives, with no record`, t.all);
    for (const [word, want, decision] of [['please-rewrite', REWRITTEN, 'rewrite'], ['please-block', BLOCKED, 'block'], ['please-revise', CORRECTED, 'revise']]) {
      s = await session(member);
      t = await turn(member, s, write(word));
      const stored = JSON.stringify(((await rpc(member, 'session.messages', {}, s)).result?.messages ?? []).filter(m => m.role === 'assistant'));
      const good = t.answer.includes(want) && t.hooks.some(h => h.decision === decision) && t.finished && stored.includes(want) && !stored.includes(word);
      check(good && (hold ? !t.shown.includes(word) : t.shown.includes(word)), `${how}: ${decision}, and the conversation keeps only the last answer`, JSON.stringify(t.hooks) + t.shown + stored);
      if (decision === 'revise') check(t.ends.includes('withdrawn') === !hold, `${how}: ${hold ? 'nobody is told of' : 'the client is told to take back'} the first answer`, t.ends.join());
    }
    t = await turn(member, await session(member), write('please-wait'));
    check(t.hooks.some(h => h.decision === 'failure') && t.finished && t.answer !== '' && !t.answer.includes('please-wait') && (!hold || !t.shown.includes('please-wait')), `${how}: no answer in time, set to stop: a notice instead`, JSON.stringify(t.hooks) + t.shown);
    t = await turn(member, await session(member, { profile: 'voice' }), write('please-block'));
    if (hold) check(t.answer.includes(BLOCKED) && !t.shown.includes('please-block'), 'held, in a voice session: only the last text is spoken', t.shown);
    else check(t.hooks.length === 0 && t.answer.includes('please-block'), "not held: it doesn't run in a voice session", JSON.stringify(t.hooks) + t.answer);
  }
  await bind([answers({ onFailure: 'allow' })]);
  t = await turn(member, await session(member), write('please-wait'));
  check(t.hooks.some(h => h.decision === 'failure' && h.on_failure === 'allow') && t.answer.includes('please-wait'), 'no answer in time, set to go on: the answer stands', JSON.stringify(t.hooks) + t.answer);
  await bind([tool({ onFailure: 'allow' })]);

  // 5. A draft's checks run in its author's test chat, and for nobody else.
  const live = ok(await call(CTL, admin, 'GET', CONFIG), 'config').config;
  ok(await call(CTL, admin, 'PUT', CONFIG + '/draft', { content: { ...before.content, hooks: [tool({ id: 'draft', tool: 'check_block' }), answers({ id: 'draft-answer', tool: 'check_block' })] }, base_version: live.version }), 'draft');
  t = await calling(admin, { metadata: { configDraft: true } }, say('hello'));
  check(t.hooks.some(h => h.binding === 'draft' && h.decision === 'block'), "a draft's check runs in the test chat", JSON.stringify(t.hooks) + t.answer);
  check(t.hooks.some(h => h.binding === 'draft-answer') && t.answer.includes(BLOCKED), 'and its check on the answer', JSON.stringify(t.hooks) + t.answer);
  t = await calling(member, {}, say('hello'));
  check(!t.hooks.some(h => h.binding.startsWith('draft')), "and not in anyone else's conversation", JSON.stringify(t.hooks));
  ok(await call(CTL, admin, 'DELETE', CONFIG + '/draft'), 'discard the draft');

  // 6. A teammate has its own: its draft blocks work_brief, which its agent's published checks don't.
  const memberId = ok(await call(AUTH, member, 'GET', '/v1/me'), 'me').user_id, title = 'Hooks ' + tag;
  const account = ok(await call(AUTH, admin, 'POST', `/v1/tenants/${TENANT}/agent-accounts`, { display_name: title, manager_user_id: memberId }), 'agent account').user_id;
  cleanup.unshift(async () => ok(await call(AUTH, admin, 'PATCH', `/v1/tenants/${TENANT}/members/${account}`, { status: 'inactive' }), 'account off'));
  const own = [{ id: 'own', on: 'before_tool_call', connector: server.id, tool: 'check_block', match: ['collab:work_brief'], onFailure: 'block' }, answers({ id: 'own-answer', tool: 'check_block', hold: true, inCalls: false })];
  const mate = ok(await call(CTL, admin, 'POST', '/v1/admin/teammates', { account, agent: 'ti', title, description: 'Tries hooks.', content: { hooks: own } }), 'teammate');
  cleanup.unshift(async () => ok(await call(CTL, admin, 'PATCH', `/v1/admin/teammates/${mate.id}`, { state: 'removed' }), 'teammate off'));
  const auto = ok(await call(AUTO, admin, 'POST', '/v1/admin/automations', { principal: account, name: title, agent: 'ti', trigger: 'event', target: 'session_per_ref', notify_user: memberId, event_kinds: ['work.offered'], instruction: 'Call work_brief on the item, its ref from the event. Then say what it answered.' }), 'automation');
  cleanup.unshift(async () => ok(await call(AUTO, admin, 'DELETE', `/v1/admin/automations/${auto.id}`), 'automation off'));
  const task = ok(await call(COLLAB, admin, 'POST', '/v1/work-items', { title: `HOOK-${tag}` }), 'task');
  await sleep(12000);
  const run = ok(await call(AUTO, admin, 'POST', `/v1/admin/automations/${auto.id}/test`, { ref: `collab:work_item:${task.id}` }), 'test run').session_id;
  let said = [];
  const last = () => said.find(m => m.source === 'hook:own-answer');
  for (const end = Date.now() + 240000; Date.now() < end && !last(); await sleep(5000)) said = (await rpc(admin, 'session.messages', {}, run)).result?.messages ?? [];
  check(said.some(m => m.role === 'tool' && JSON.stringify(m).includes(BLOCKED)), "a teammate's own check stops its call", JSON.stringify(said));
  check(last()?.text.includes(BLOCKED), 'and its own check replaces its answer', JSON.stringify(said));

  // 7. Control keeps what a published check uses, and turning the server off always works.
  r = await server.publish(['check_message']);
  check(r.status === 422 && JSON.stringify(r.body).includes('check_call') && JSON.stringify(r.body).includes(title), 'publishing without a tool in use is refused, naming the teammate too', JSON.stringify(r.body));
  await bind([tool()]);
  ok(await call(CTL, admin, 'POST', server.at + '/disable', { version: await server.version() }), 'disable');
  await sleep(12000);
  t = await calling(member, {}, say('hello'));
  check(t.hooks.some(h => h.decision === 'failure' && h.on_failure === 'block') && !t.all.includes(BLOCKED), 'with the server off, a check set to stop stops the call', JSON.stringify(t.hooks) + t.answer);
} finally {
  for (const f of cleanup) await f().catch(e => { failures++; console.log('cleanup:', e.message); });
  console.log('cleanup done');
}
console.log(failures ? `${failures} check(s) failed` : 'PASS tenant hooks on the cluster');
process.exit(failures ? 1 : 0);
