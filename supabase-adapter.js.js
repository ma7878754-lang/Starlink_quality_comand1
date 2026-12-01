(function (global) {
  'use strict';
  function create(sb, session) {
    const uid = session.user.id;
    const email = String(session.user.email || '').toLowerCase();
    const clone = (x) => JSON.parse(JSON.stringify(x));
    let levelP = null;
    const level = () => levelP || (levelP = (async () => {
      try {
        const r = await sb.from('members').select('level').eq('email', email).maybeSingle();
        return r && r.data ? r.data.level : 0;
      } catch (e) { return 0; }
    })());
        const subs = new Set();
    const canon = (x) => JSON.stringify(x, (k, v) => (v && typeof v === 'object' && !Array.isArray(v)) ? Object.keys(v).sort().reduce((o, key) => (o[key] = v[key], o), {}) : v);
    const echo = new Map();   // our own writes, already shown locally
    let ch = null, everSub = false, hiddenAt = Date.now();
    function startHub() {
      if (ch) return;
      ch = sb.channel('docs-hub').on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, (p) => {
        const row = p.eventType === 'DELETE' ? p.old : p.new;
        if (!row || !row.path) return;
        if (p.eventType !== 'DELETE' && echo.get(row.path) === canon(row.data)) { echo.delete(row.path); return; }
        subs.forEach((s) => s.onEvent(p.eventType, row));
      }).subscribe((st) => {
        if (st === 'SUBSCRIBED') { if (everSub) subs.forEach((s) => s.load()); everSub = true; }
      });
    }
    try { document.addEventListener('visibilitychange', () => { if (document.hidden) hiddenAt = Date.now(); else if (Date.now() - hiddenAt > 30000) subs.forEach((s) => s.load()); }); } catch (e) {}
    const snapOf = (map, q) => {
      let docs = [...map.entries()].map(([id, data]) => ({ id, data: () => data }));
      if (q && q.ob) {
        docs.sort((a, b) => {
          const x = a.data()[q.ob], y = b.data()[q.ob];
          const c = x === y ? 0 : (x === undefined ? -1 : y === undefined ? 1 : x < y ? -1 : 1);
          return q.dir === 'desc' ? -c : c;
        });
      }
      if (q && q.lm) docs = docs.slice(0, q.lm);
      return { docs, empty: !docs.length, size: docs.length, forEach: (f) => docs.forEach(f) };
    };
    async function fetchAll(build) {
      const step = 1000;
      const first = await build().range(0, step - 1);
      if (first.error) throw first.error;
      let out = first.data;
      if (out.length < step) return out;
      for (let from = step; ; from += step * 4) {
        const parts = await Promise.all([0, 1, 2, 3].map((i) => build().range(from + i * step, from + (i + 1) * step - 1)));
        let short = false;
        for (const r of parts) { if (r.error) throw r.error; out = out.concat(r.data); if (r.data.length < step) short = true; }
        if (short) break;
      }
      return out;
    }

    const errOf = (e) => ({ code: (e && (e.code || e.status)) || 'error', message: (e && e.message) || String(e) });
        const known = new Map();  // path -> last data seen (for merges)
    function local(kind, path, d) {
      const parts = path.split('/'), id = parts.pop(), coll = parts.join('/');
      if (kind === 'DELETE') { known.delete(path); subs.forEach((s) => s.onEvent('DELETE', { path, coll, id })); return; }
      const data = kind === 'MERGE' ? Object.assign({}, known.get(path) || {}, d) : d;
      known.set(path, data);
      echo.set(path, canon(data));
      setTimeout(() => echo.delete(path), 15000);
      subs.forEach((s) => s.onEvent('UPDATE', { path, coll, id, data }));
    }
    function docRef(path) {
      return {
        path,
        async get() {
                    if (path === 'data/users/' + uid + '/cred') return { exists: true, id: 'cred', data: () => ({ salt: '', hash: '', iter: 1, setAt: Date.now() }) };
          const r = await sb.from('docs').select('data').eq('path', path).maybeSingle();
          if (r.error) throw errOf(r.error);
          if (r.data) known.set(path, r.data.data);
          return { exists: !!r.data, data: () => (r.data ? clone(r.data.data) : undefined), id: path.split('/').pop() };
        },
        async set(data) {
          const d = clone(data);
          const r = await sb.from('docs').upsert({ path, data: d }, { onConflict: 'path' });
          if (r.error) throw errOf(r.error);
          local('UPSERT', path, d);
        },
        async update(patch) {
          const pt = clone(patch);
          const r = await sb.rpc('doc_update', { p: path, patch: pt });
          if (r.error) throw errOf(r.error);
          local('MERGE', path, pt);
        },
        async delete() {
          const r = await sb.from('docs').delete().eq('path', path);
          if (r.error) throw errOf(r.error);
          local('DELETE', path);
        },
        onSnapshot(f, e) {
          let cur; let dead = false;
          let pend = false;
          const emit = () => { if (pend || dead) return; pend = true; setTimeout(() => { pend = false; if (!dead) f({ exists: cur !== undefined, data: () => cur, id: path.split('/').pop() }); }, 0); };
          const s = {
            load: async () => {
              try { const r = await sb.from('docs').select('data').eq('path', path).maybeSingle(); if (r.error) throw r.error; cur = r.data ? r.data.data : undefined; if (r.data) known.set(path, cur); emit(); }
              catch (x) { if (e && !dead) e(errOf(x)); }
            },
            onEvent: (t, row) => { if (row.path !== path) return; cur = t === 'DELETE' ? undefined : row.data; if (t !== 'DELETE') known.set(path, cur); emit(); },
          };
          subs.add(s); startHub(); s.load();
          return () => { dead = true; subs.delete(s); };
        },
      };
    }
    function collRef(name) {
      const q = { ob: null, dir: 'asc', lm: null, wh: [] };
      const o = {
        doc: (id) => docRef(name + '/' + id),
        where(k, op, v) { q.wh.push([k, op, v]); return o; },
        orderBy(k, d) { q.ob = k; q.dir = d || 'asc'; return o; },
        limit(n) { q.lm = n; return o; },
        async get() {
          const rows = await fetchAll(() => sb.from('docs').select('path,id,data').eq('coll', name).order('path'));
          const m = new Map(rows.map((r) => [r.id, r.data])); rows.forEach((r) => known.set(r.path, r.data));
          return snapOf(filterWhere(m, q), q);
        },
        onSnapshot(f, e) {
          const map = new Map(); let dead = false;
          let pend = false;
          const emit = () => { if (pend || dead) return; pend = true; setTimeout(() => { pend = false; if (!dead) f(snapOf(filterWhere(map, q), q)); }, 0); };
          const s = {
            load: async () => {
              try {
                const rows = await fetchAll(() => sb.from('docs').select('path,id,data').eq('coll', name).order('path'));
                map.clear(); rows.forEach((r) => { map.set(r.id, r.data); known.set(r.path, r.data); }); emit();
              } catch (x) { if (e && !dead) e(errOf(x)); }
            },
            onEvent: (t, row) => {
              if (row.coll !== name) return;
              if (t === 'DELETE') { map.delete(row.id); known.delete(row.path); } else { map.set(row.id, row.data); known.set(row.path, row.data); }
              emit();
            },
          };
          subs.add(s); startHub(); s.load();
          return () => { dead = true; subs.delete(s); };
        },
      };
      return o;
    }
    function filterWhere(map, q) {
      if (!q.wh.length) return map;
      const out = new Map();
      map.forEach((d, id) => {
        const ok = q.wh.every(([k, op, v]) => {
          const x = d[k];
          return op === '==' ? x === v : op === '!=' ? x !== v : op === '<' ? x < v : op === '<=' ? x <= v : op === '>' ? x > v : op === '>=' ? x >= v : true;
        });
        if (ok) out.set(id, d);
      });
      return out;
    }
    const db = {
      collection: collRef,
      doc: (p) => docRef(p),
    };
        const meta = session.user.user_metadata || {};
    const user = {
      isOwner: async () => (await level()) >= 4,
      canEdit: async () => (await level()) >= 3,
      can: async (n) => { const l = await level(); return n === 'data.write' ? l >= 2 : l >= 1; },
      id: async () => uid,
      me: async () => ({ email, name: meta.name || meta.full_name || '' }),
      profiles: async (ids) => { const o = {}; (ids || []).forEach((i) => { o[i] = { name: i === uid ? (meta.name || '') : '' }; }); return o; },
    };
        const downloads = {
      async save({ filename, data }) {
        const blob = data instanceof Blob ? data : new Blob([data], { type: 'application/octet-stream' });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url; a.download = filename || 'download';
        document.body.appendChild(a); a.click(); a.remove();
        setTimeout(() => URL.revokeObjectURL(url), 4000);
      },
    };
        const artifact = {
      async publish(html) {
        const r = await sb.from('pages').insert({ html, created_by: email }).select('id').single();
        if (r.error) throw errOf(r.error);
        setTimeout(() => { try { global.location.reload(); } catch (e) {} }, 2500);   // fallback if realtime is slow
      },
    };
    try { sb.from('docs').upsert({ path: 'logins/' + uid + '-' + Date.now(), data: { email, name: email.split('@')[0], ts: Date.now() } }).then(function () {}, function () {}); } catch (e) {}
    const NS = { db, user, downloads, artifact };
    return { use: async (n) => NS[n] || null, _level: level };
  }
  global.SBAdapter = { create };
})(typeof window !== 'undefined' ? window : globalThis);
