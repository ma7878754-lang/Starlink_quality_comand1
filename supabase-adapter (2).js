/* supabase-adapter.js — gives the dashboard the same `window.claude.use(name)` API it
   already uses on Claude, backed by Supabase (Postgres + Realtime + Auth).
   Contains no secrets: only the public anon key from config.js is used, and every
   read/write is checked by Row-Level Security (see supabase/schema.sql). */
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

    /* ---------- realtime hub: one channel, dispatch by path / collection ---------- */
    const subs = new Set();
    let ch = null, everSub = false;
    function startHub() {
      if (ch) return;
      ch = sb.channel('docs-hub').on('postgres_changes', { event: '*', schema: 'public', table: 'docs' }, (p) => {
        const row = p.eventType === 'DELETE' ? p.old : p.new;
        if (!row || !row.path) return;
        subs.forEach((s) => s.onEvent(p.eventType, row));
      }).subscribe((st) => {
        if (st === 'SUBSCRIBED') { if (everSub) subs.forEach((s) => s.load()); everSub = true; }
      });
    }
    try { document.addEventListener('visibilitychange', () => { if (!document.hidden) subs.forEach((s) => s.load()); }); } catch (e) {}

    const snapOf = (map, q) => {
      let docs = [...map.entries()].map(([id, data]) => ({ id, data: () => clone(data) }));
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
      const out = []; const step = 1000;
      for (let from = 0; ; from += step) {
        const r = await build().range(from, from + step - 1);
        if (r.error) throw r.error;
        out.push(...r.data);
        if (r.data.length < step) break;
      }
      return out;
    }

    const errOf = (e) => ({ code: (e && (e.code || e.status)) || 'error', message: (e && e.message) || String(e) });

    /* ---------- document / collection refs ---------- */
    function docRef(path) {
      return {
        path,
        async get() {
          const r = await sb.from('docs').select('data').eq('path', path).maybeSingle();
          if (r.error) throw errOf(r.error);
          return { exists: !!r.data, data: () => (r.data ? clone(r.data.data) : undefined), id: path.split('/').pop() };
        },
        async set(data) {
          const r = await sb.from('docs').upsert({ path, data: clone(data) }, { onConflict: 'path' });
          if (r.error) throw errOf(r.error);
        },
        async update(patch) {
          const r = await sb.rpc('doc_update', { p: path, patch: clone(patch) });
          if (r.error) throw errOf(r.error);
        },
        async delete() {
          const r = await sb.from('docs').delete().eq('path', path);
          if (r.error) throw errOf(r.error);
        },
        onSnapshot(f, e) {
          let cur; let dead = false;
          const emit = () => { if (!dead) f({ exists: cur !== undefined, data: () => clone(cur), id: path.split('/').pop() }); };
          const s = {
            load: async () => {
              try { const r = await sb.from('docs').select('data').eq('path', path).maybeSingle(); if (r.error) throw r.error; cur = r.data ? r.data.data : undefined; emit(); }
              catch (x) { if (e && !dead) e(errOf(x)); }
            },
            onEvent: (t, row) => { if (row.path !== path) return; cur = t === 'DELETE' ? undefined : row.data; emit(); },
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
          const m = new Map(rows.map((r) => [r.id, r.data]));
          return snapOf(filterWhere(m, q), q);
        },
        onSnapshot(f, e) {
          const map = new Map(); let dead = false;
          const emit = () => { if (!dead) f(snapOf(filterWhere(map, q), q)); };
          const s = {
            load: async () => {
              try {
                const rows = await fetchAll(() => sb.from('docs').select('path,id,data').eq('coll', name).order('path'));
                map.clear(); rows.forEach((r) => map.set(r.id, r.data)); emit();
              } catch (x) { if (e && !dead) e(errOf(x)); }
            },
            onEvent: (t, row) => {
              if (row.coll !== name) return;
              if (t === 'DELETE') map.delete(row.id); else map.set(row.id, row.data);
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

    /* ---------- user ---------- */
    const meta = session.user.user_metadata || {};
    const user = {
      isOwner: async () => (await level()) >= 4,
      canEdit: async () => (await level()) >= 3,
      can: async (n) => { const l = await level(); return n === 'data.write' ? l >= 2 : l >= 1; },
      id: async () => uid,
      me: async () => ({ email, name: meta.name || meta.full_name || '' }),
      profiles: async (ids) => { const o = {}; (ids || []).forEach((i) => { o[i] = { name: i === uid ? (meta.name || '') : '' }; }); return o; },
    };

    /* ---------- downloads ---------- */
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

    /* ---------- Publish update ---------- */
    const artifact = {
      async publish(html) {
        const r = await sb.from('pages').insert({ html, created_by: email }).select('id').single();
        if (r.error) throw errOf(r.error);
        setTimeout(() => { try { global.location.reload(); } catch (e) {} }, 2500);   // fallback if realtime is slow
      },
    };

    /* ---------- Storage (Knowledge Test media). Public bucket "ktmedia"; only administrators (level 3+) may write. ---------- */
    const storage = {
      async upload(file) {
        if ((await level()) < 3) throw { code: 'forbidden', message: 'Only administrators can upload media.' };
        const ext = (String(file.name || '').split('.').pop() || 'bin').toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 5) || 'bin';
        const rnd = (global.crypto && global.crypto.randomUUID) ? global.crypto.randomUUID() : String(Date.now()) + Math.random().toString(36).slice(2);
        const path = 'kt/' + rnd + '.' + ext;
        const r = await sb.storage.from('ktmedia').upload(path, file, { contentType: file.type || undefined, cacheControl: '31536000', upsert: false });
        if (r.error) throw errOf(r.error);
        const u = sb.storage.from('ktmedia').getPublicUrl(path);
        return { url: u.data.publicUrl, path };
      },
      async remove(path) {
        if ((await level()) < 3) return;
        try { await sb.storage.from('ktmedia').remove([path]); } catch (e) {}
      },
    };

    const NS = { db, user, downloads, artifact, storage };
    return { use: async (n) => NS[n] || null, _level: level };
  }

  global.SBAdapter = { create };
})(typeof window !== 'undefined' ? window : globalThis);
