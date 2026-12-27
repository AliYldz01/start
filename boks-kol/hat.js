/* Telefon ile PC arasındaki hat. Önce doğrudan bağlantı (WebRTC), olmazsa şifreli aktarıcı.
   Gizli anahtar yalnız karekodda durur; aktarıcı içeriği okuyamaz. */
(function (kok) {
  // Sıra önemli (27.12'de ölçüldü): HiveMQ saniyede 30 karenin hepsini geçiriyor, EMQX her bağlantıdan saniyede yalnız 10 ileti geçirip gerisini siliyor. EMQX yedek; ona seyrek ama eşit aralıkla yollanır
  const ARACI = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'], ARA = [0, 125]
  // PeerJS'in kendi aktarıcı sunucuları artık yok (adresleri çözülmüyor); doğrudan yol için iki ayrı adres bulucu
  const BUZ = { config: { iceServers: [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }] } }
  const enc = new TextEncoder(), dec = new TextDecoder()
  const ozet = async s => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(s)))
  class Hat {
    constructor(gizli, pcMi, olay, tekli) { this.tekli = tekli; // oda: ilk bağlanan kalır
      this.g = gizli; this.pc = pcMi; this.olay = olay; this.p2p = null; this.mq = []; this.son = 0; this.yol = ''; this.kapali = false }
    async ac() {
      this.id = 'bokskol-' + Array.from((await ozet(this.g + '|id')).slice(0, 12), x => x.toString(16).padStart(2, '0')).join('')
      this.key = await crypto.subtle.importKey('raw', await ozet(this.g + '|anahtar'), 'AES-GCM', false, ['encrypt', 'decrypt'])
      this.peerAc(); this.araciAc()
      this.sayac = setInterval(() => this.bak(), 1000)
    }
    kapat() { this.kapali = true; clearInterval(this.sayac); try { this.peer && this.peer.destroy() } catch (e) {} this.mq.forEach(m => m.end(true)) }
    // --- doğrudan ---
    peerAc() {
      if (this.kapali) return
      try { this.peer && this.peer.destroy() } catch (e) {}
      const p = this.peer = this.pc ? new kok.Peer(this.id, BUZ) : new kok.Peer(BUZ)
      p.on('open', () => { if (!this.pc) this.baglan() })
      p.on('connection', c => this.takip(c))
      p.on('disconnected', () => { if (!this.kapali && this.peer === p) setTimeout(() => { try { !p.destroyed && p.reconnect() } catch (e) {} }, 2000) })
      p.on('error', e => {
        if (this.kapali || this.peer !== p) return
        if (e.type === 'peer-unavailable') setTimeout(() => this.baglan(), 3000)
        else if (['unavailable-id', 'network', 'server-error', 'socket-error', 'socket-closed'].includes(e.type)) { clearTimeout(this.yeni); this.yeni = setTimeout(() => this.peerAc(), 5000) }
      })
    }
    baglan() {
      if (this.kapali || (this.p2p && this.p2p.open) || !this.peer || this.peer.destroyed || this.peer.disconnected) return
      this.denendi = Date.now(); this.takip(this.peer.connect(this.id, { reliable: false, serialization: 'raw' }))
    }
    takip(c) {
      c.on('open', () => { if (this.tekli && this.pc && this.p2p && this.p2p !== c && this.p2p.open && Date.now() - this.son < 5000) { c.close(); return } if (this.p2p && this.p2p !== c) { try { this.p2p.close() } catch (e) {} } this.p2p = c; this.bak() })
      c.on('data', d => this.geldi(d, 'doğrudan'))
      const bit = () => { if (this.p2p === c) { this.p2p = null; this.bak() } }
      c.on('close', bit); c.on('error', bit)
    }
    // --- aktarıcı ---
    araciAc() {
      const al = 'bokskol/' + this.id + (this.pc ? '/t' : '/p'); this.ver = 'bokskol/' + this.id + (this.pc ? '/p' : '/t')
      this.mq = ARACI.map((u, i) => {
        const m = kok.mqtt.connect(u, { clientId: 'bk' + Math.random().toString(36).slice(2, 12), keepalive: 20, reconnectPeriod: 4000, connectTimeout: 8000, queueQoSZero: false })
        m.on('connect', () => m.subscribe(al, { qos: 0 })); m.ara = ARA[i]; m.duy = m.gon = 0; m.on('message', (t, b) => this.geldi(b, 'aktarıcı', m)); m.on('error', () => {})
        return m
      })
    }
    get aciksa() { return !!(this.p2p && this.p2p.open) }
    bak() {
      const canli = Date.now() - this.son < 3500, y = !canli ? '' : this.gelenYol
      if (y !== this.yol) { this.yol = y; this.olay.durum && this.olay.durum(y) }
      if (!this.pc && !this.aciksa && this.peer && this.peer.open && Date.now() - (this.denendi || 0) > 9000) this.baglan()
      if (!this.pc || canli) this.json({ ping: performance.now() }, false, 'hepsi')
    }
    async geldi(d, yol, m) {
      try {
        const u = d instanceof ArrayBuffer ? new Uint8Array(d) : ArrayBuffer.isView(d) ? new Uint8Array(d.buffer, d.byteOffset, d.byteLength) : new Uint8Array(await d.arrayBuffer())
        const a = new Uint8Array(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u.slice(0, 12) }, this.key, u.slice(12)))
        this.son = Date.now(); this.gelenYol = yol; if (m) m.duy = this.son
        if (a[0] === 1) { const v = new DataView(a.buffer, 1), t = v.getFloat64(0), g = v.getFloat32(8), p = new Float32Array(66); for (let i = 0; i < 66; i++) p[i] = v.getFloat32(12 + i * 4); this.olay.kare && this.olay.kare(t, p, g) }
        else {
          const j = JSON.parse(dec.decode(a.subarray(1)))
          if (j.ping !== undefined) this.json({ pong: j.ping }, false, m); else if (j.pong !== undefined) this.olay.gecikme && this.olay.gecikme(performance.now() - j.pong)
          else this.olay.mesaj && this.olay.mesaj(j)
        }
        if (!this.yol) this.bak()
      } catch (e) { /* bize ait olmayan ya da bozuk paket */ }
    }
    async yolla(a, canli, ozel) {
      const iv = crypto.getRandomValues(new Uint8Array(12)), s = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, this.key, a)), u = new Uint8Array(12 + s.length)
      u.set(iv); u.set(s, 12)
      if (this.aciksa) { const dc = this.p2p.dataChannel; if (a[0] === 1 && dc && dc.bufferedAmount > 3000) return; try { this.p2p.send(u.buffer) } catch (e) {} return }
      const v = kok.Buffer ? kok.Buffer.from(u) : u, an = Date.now(), bagli = this.mq.filter(x => x.connected), yay = x => x.publish(this.ver, v, { qos: 0 })
      if (ozel === 'hepsi') { bagli.forEach(yay); return }      // yoklama bütün aktarıcılardan gider: iki taraf da hangisinin açık olduğunu öğrenir
      const m = (ozel && ozel.connected && ozel) || bagli.find(x => an - x.duy < 4000) || bagli[0]; if (!m) return
      if (canli) { const st = m.stream && m.stream.socket; if (st && st.bufferedAmount > 2500) return; if (an - m.gon < m.ara) return; m.gon = an }      // hat tıkalıysa eski kare birikmez, atılır
      yay(m)
    }
    kare(t, p, g) { const b = new Uint8Array(1 + 12 + 264), v = new DataView(b.buffer, 1); b[0] = 1; v.setFloat64(0, t); v.setFloat32(8, g); for (let i = 0; i < 66; i++) v.setFloat32(12 + i * 4, p[i]); return this.yolla(b, true) }
    akis(o) { const dc = this.aciksa && this.p2p.dataChannel; if (dc && dc.bufferedAmount > 6000) return; return this.json(o, true) } // canlı veri: hat tıkalıysa eski kare atılır
    json(o, canli, ozel) { const j = enc.encode(JSON.stringify(o)), b = new Uint8Array(1 + j.length); b[0] = 2; b.set(j, 1); return this.yolla(b, canli, ozel) }
  }
  kok.Hat = Hat
})(typeof window !== 'undefined' ? window : globalThis)
