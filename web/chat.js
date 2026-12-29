const el = id => document.getElementById(id);
const log = el('log');
let user = '', cursor = 0, room = '', online = false, sending = false;
const own = new Set();
const pending = new Map();
let active = location.origin, anchor = null, generation = 0;
const backups = new Set([active]);

function status(up) {
  online = up;
  el('status').textContent = up ? 'Online' : 'Offline';
  el('status').classList.toggle('online', up);
  el('enter').disabled = !up;
  el('send').disabled = !up;
}

function showView(view, beats = []) {
  const members = el('members');
  const text = view.map(([ip, port], i) =>
    (i ? 'Follower' : 'Leader') + '  ' + ip + ':' + port + '  ·  ' + (beats[i] || 'waiting')
  ).join('\n') || 'No active servers';
  if (members.textContent !== text) {
    members.textContent = text;
    el('count').textContent = view.length;
  }
}

function display(msg) {
  const item = document.createElement('article');
  if (own.has(msg.message_id)) item.className = 'mine';
  const label = document.createElement('div');
  label.textContent = msg.username + '  ·  #' + msg.seq;
  const body = document.createElement('span');
  body.textContent = msg.content;
  item.append(label, body);
  log.append(item);
}

function headers() {
  return room ? {'X-Orbit-Room': room} : {};
}

async function flush() {
  if (sending || !online || !pending.size) return;
  const epoch = generation;
  sending = true;
  try {
    for (const [id, entry] of pending) {
      if (epoch !== generation || !online) break;
      if (Date.now() - entry.at < 2500 && entry.origin === active) continue;
      entry.at = Date.now();
      entry.origin = active;
      const response = await fetch(active + '/messages', {
        method: 'POST', headers: {...headers(), 'Content-Type': 'application/json'},
        body: JSON.stringify(entry.msg), signal: AbortSignal.timeout(2500)
      });
      if (epoch !== generation) break;
      if (response.status === 400) {
        pending.delete(id);
        if (!el('message').value) el('message').value = entry.msg.content;
        el('error').textContent = 'Message rejected. Use printable text only.';
      } else if (!response.ok) break;
      // Only a sequenced echo confirms delivery. Keep the ID across retries.
    }
  } catch {
    // The next successful poll retries after catching up.
  } finally {
    sending = false;
  }
}

async function poll() {
  let delay = 650, electing = false;
  const start = cursor, epoch = generation;
  try {
    let data;
    for (const origin of new Set([active, ...backups])) {
      if (generation !== epoch) return;
      try {
        const response = await fetch(origin + '/messages?after=' + start,
          {headers: headers(), signal: AbortSignal.timeout(1800)});
        if (!response.ok) continue;
        const candidate = await response.json();
        if (epoch !== generation) return;
        if ((room && room !== candidate.room) || !candidate.room) continue;
        room = candidate.room;
        for (const port of candidate.web_ports || []) {
          if (Number.isInteger(port) && port > 0 && port <= 65535)
            backups.add('http://' + location.hostname + ':' + port);
        }
        electing ||= candidate.electing;
        if (!candidate.online || candidate.last < start || candidate.anchor !== anchor) continue;
        data = candidate;
        active = origin;
        break;
      } catch {
        // Try the next known local HTTP listener without leaving the tab.
      }
    }
    if (!data) throw Error();
    status(true);
    showView(data.view, data.beats);
    el('server').textContent = data.role;
    el('port').title = 'Connected via ' + active;
    el('port').textContent = 'TCP ' + data.port + ' · Term ' + data.term;
    el('seq').textContent = '#' + data.last;
    if (!user || epoch !== generation) return;
    const bottom = log.scrollHeight - log.clientHeight - log.scrollTop < 50;
    for (const msg of data.messages) {
      if (msg.seq !== cursor + 1) throw Error();
      display(msg);
      cursor = msg.seq;
      anchor = msg.message_id;
      pending.delete(anchor);
    }
    if (bottom || start === 0) log.scrollTop = log.scrollHeight;
    if (cursor < data.last) delay = 0;
    else flush();
    if (pending.size) el('status').textContent = 'Sending (' + pending.size + ')';
  } catch {
    status(false);
    el('status').textContent = electing ? 'Electing…' : 'Reconnecting…';
    showView([]);
    delay = 900;
  } finally {
    setTimeout(poll, delay);
  }
}

function changeUser(name) {
  generation++;
  anchor = null;
  pending.clear();
  user = name;
  cursor = 0;
  own.clear();
  log.replaceChildren();
  el('welcome').hidden = !!name;
  log.hidden = el('compose').hidden = el('leave').hidden = !name;
  el('message').value = el('error').textContent = '';
  el(name ? 'message' : 'name').focus();
}

el('join').onsubmit = event => {
  event.preventDefault();
  const name = el('name').value.trim();
  if (!name || [...name].length > 32 || /[\p{C}\p{Z}]/u.test(name.replaceAll(' ', ''))) {
    el('error').textContent = 'Use 1–32 printable characters.';
  } else if (online) changeUser(name);
};
el('leave').onclick = () => {
  if (!pending.size || confirm('Leave and stop retrying unconfirmed messages?')) changeUser('');
};
el('compose').onsubmit = async event => {
  event.preventDefault();
  if (!online || !user) return;
  const field = el('message');
  const content = field.value;
  if (!content.trim() || [...content].length > 2000) {
    el('error').textContent = 'Use 1–2000 printable characters.';
    return;
  }
  const id = crypto.randomUUID().replaceAll('-', '');
  own.add(id);
  pending.set(id, {at: 0, msg: {type:'CHAT', username:user, content, message_id:id}});
  field.value = el('error').textContent = '';
  el('status').textContent = 'Sending (' + pending.size + ')';
  field.focus();
  flush();
};
poll();
