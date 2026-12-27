// Sayfa ve algılama dosyaları telefonda saklanır. Sayfa önce ağdan (3 sn içinde gelmezse saklanandan), büyük dosyalar önce saklanandan
const AD = 'kroshe-1'
const ON = ['./', '../hat.js?v=304', '../kroshe.png', '../lib/peerjs.min.js', '../lib/mqtt.min.js', '../lib/vision_bundle.mjs', '../lib/vision_wasm_internal.js', '../lib/vision_wasm_internal.wasm', '../lib/pose_landmarker_full.task']
self.addEventListener('install', e => { self.skipWaiting(); e.waitUntil(caches.open(AD).then(c => Promise.all(ON.map(u => c.add(u).catch(() => {}))))) })
self.addEventListener('activate', e => e.waitUntil(caches.keys().then(l => Promise.all(l.filter(k => k.startsWith('kroshe-') && k !== AD).map(k => caches.delete(k)))).then(() => self.clients.claim())))
self.addEventListener('fetch', e => {
  const u = new URL(e.request.url); if (e.request.method !== 'GET' || u.origin !== location.origin || !u.pathname.includes('/boks-kol/')) return
  const agdan = async c => { const r = await fetch(e.request); if (r.ok && r.status === 200) c.put(e.request, r.clone()); return r }
  e.respondWith(caches.open(AD).then(async c => {
    const s = await c.match(e.request, { ignoreSearch: false }); if (s && u.pathname.includes('/lib/')) return s
    if (!s) return agdan(c)
    return Promise.race([agdan(c).catch(() => s), new Promise(r => setTimeout(() => r(s), 3000))])
  }))
})
