// Run the unmodified browser script with simulated page elements and HTTP outages.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(__dirname + '/web/chat.js', 'utf8');

for (const delivered of [true, false]) {
  test('browser failover with lost response, original delivered = ' + delivered, async () => {
    const elements = {};
    function element() {
      return {value: '', children: [], focus() {}, classList: {toggle() {}},
        append(...items) {this.children.push(...items);},
        replaceChildren() {this.children = [];}};
    }
    const document = {getElementById: id => elements[id] ??= element(), createElement: element};
    const origin = 'http://127.0.0.1:8082';
    const posts = [];
    let next, dead = false;
    const history = [{username:'Bob', content:'before', seq:1, message_id:'first'}];
    const fetch = async (url, opts) => {
      const target = new URL(url);
      if (target.port === '8082' && dead) throw Error('connection refused');
      if (target.port !== '8082') assert.equal(opts.headers['X-Orbit-Room'], 'room');
      if (opts.method === 'POST') {
        const msg = JSON.parse(opts.body);
        posts.push(msg.message_id);
        if (!dead) {
          dead = true;
          if (delivered) history.push({...msg, seq:history.length + 1});
          throw Error('response lost');
        }
        history.push({...msg, seq:history.length + 1});
        return {ok:true, status:202};
      }
      const after = Number(target.searchParams.get('after'));
      return {ok:true, json:async () => ({
        room:target.port === '8081' ? 'different-room' : 'room',
        port:Number(target.port)-3078, role:'Follower', term:1, online:true,
        view:[], web_ports:[8082,8081,8080], last:history.length,
        anchor:history[after-1]?.message_id ?? null, messages:history.slice(after)
      })};
    };
    vm.runInNewContext(source, {document, location:new URL(origin), fetch, AbortSignal,
      crypto:{randomUUID:()=> 'same-id'}, setTimeout: fn => {next = fn;}});
    await new Promise(resolve => setImmediate(resolve));
    const event = {preventDefault() {}};
    document.getElementById('name').value = 'Alice';
    elements.join.onsubmit(event);
    await next();
    elements.message.value = 'sent';
    await elements.compose.onsubmit(event);
    elements.message.value = 'draft';
    history.push({username:'Bob', content:'during', seq:history.length + 1, message_id:'other'});
    await next();
    await next();
    assert.match(elements.port.textContent, /TCP 5002 /);
    assert.deepEqual(posts, delivered ? ['sameid'] : ['sameid','sameid']);
    assert.equal(elements.message.value, 'draft');
    assert.equal(elements.log.children.length, 3);
    assert.equal(elements.log.children.filter(el => el.className === 'mine').length, 1);
    assert.equal(elements.status.textContent, 'Online');
  });
}
