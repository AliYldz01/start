/* Telefon ile PC arasındaki hat. Önce doğrudan bağlantı (WebRTC), olmazsa şifreli aktarıcı.
   Gizli anahtar yalnız karekodda durur; aktarıcı içeriği okuyamaz. */
(function (kok) {
  // Sıra önemli (27.12'de ölçüldü): HiveMQ saniyede 30 karenin hepsini geçiriyor, EMQX her bağlantıdan saniyede yalnız 10 ileti geçirip gerisini siliyor. EMQX yedek; ona seyrek ama eşit aralıkla yollanır
  const ARACI = ['wss://broker.hivemq.com:8884/mqtt', 'wss://broker.emqx.io:8084/mqtt'], ARA = [0, 125]
  // PeerJS'in kendi aktarıcı sunucuları artık yok (adresleri çözülmüyor); doğrudan yol için iki ayrı adres bulucu
  const BUZ = { config: { iceServers: [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478'] }] } }
  const enc = new TextEncoder(), dec = new TextDecoder()
  const ozet = async s => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(s)))
  // Yerel istek gövdesi: arka arkaya [uzunluk 2 bayt][şifreli paket]
  const kat = l => { const u = new Uint8Array(l.reduce((n, x) => n + 2 + x.length, 0)); let i = 0; for (const x of l) { u[i] = x.length >> 8; u[i + 1] = x.length & 255; u.set(x, i + 2); i += 2 + x.length } return u }
  const boz = u => { const l = []; for (let i = 0; i + 2 <= u.length;) { const n = u[i] << 8 | u[i + 1]; if (!n || i + 2 + n > u.length) break; l.push(u.slice(i + 2, i + 2 + n)); i += 2 + n } return l }
  const bek = ms => new Promise(r => setTimeout(r, ms))
  class Hat {
    constructor(gizli, pcMi, olay, tekli) { this.tekli = tekli; // oda: ilk bağlanan kalır
      this.g = gizli; this.pc = pcMi; this.olay = olay; this.p2p = null; this.mq = []; this.son = 0; this.yol = ''; this.kapali = false; this.yk = []; this.yAn = 0; this.yad = []; this.yurl = ''; this.uc = 0; this.kan = null; this.kanAn = 0; this.yson = null; this.ys = 0 }
    async ac() {
      this.id = 'bokskol-' + Array.from((await ozet(this.g + '|id')).slice(0, 12), x => x.toString(16).padStart(2, '0')).join('')
      this.key = await crypto.subtle.importKey('raw', await ozet(this.g + '|anahtar'), 'AES-GCM', false, ['encrypt', 'decrypt'])
      this.hazir = true; this.peerAc(); this.araciAc(); if (this.yad.length) this.yerelAra()
      this.sayac = setInterval(() => this.bak(), 1000)
    }
    kapat() { this.kapali = true; try { this.rtc && this.rtc.close() } catch (e) {} clearInterval(this.sayac); try { this.peer && this.peer.destroy() } catch (e) {} this.mq.forEach(m => m.end(true)) }
    // --- yerel: veri internete çıkmaz. Telefon bilgisayardaki küçük sunucuya yazar, cevabı aynı istekten alır; açılabilirse üstüne UDP kanalı kurulur ---
    get yerelMi() { return Date.now() - this.yAn < 1600 }
    yerelKoy(l, kapi) {      // telefon: karekoddan ya da bilgisayarın mesajından gelen ev içi adresler
      if (this.pc || !Array.isArray(l) || !(kapi > 1023 && kapi < 65536)) return
      l = l.filter(x => /^(10|192\.168|172\.(1[6-9]|2\d|3[01]))\.[\d.]+$/.test(x)).slice(0, 4).map(x => 'http://' + x + ':' + kapi); const k = l.join(); if (!k || k === this.yad.join()) return
      this.yad = l; if (this.hazir) this.yerelAra()
    }
    async yPost(url, l, sure) {
      const ac = new AbortController(), z = setTimeout(() => ac.abort(), sure)
      try { const r = await fetch(url + '/h/' + this.id, { method: 'POST', body: kat(l), targetAddressSpace: 'local', cache: 'no-store', signal: ac.signal }); if (!r.ok) throw new Error('' + r.status); return new Uint8Array(await r.arrayBuffer()) } finally { clearTimeout(z) }
    }
    async yerelAra() {      // bütün adresler denenir, en hızlısı seçilir (kablo takılıysa kablo kazanır)
      if (this.araniyor || this.kapali) { this.yeniden = this.araniyor; return } this.araniyor = true; this.arAn = Date.now()
      const p = await this.sifrele(this.jb({ yok: 1 })), olc = async u => { try { await this.yPost(u, [p], this.izinli ? 2500 : 25000); this.izinli = true; let e = 1e9; for (let i = 0; i < 4; i++) { const t = performance.now(); await this.yPost(u, [p], 1500); e = Math.min(e, performance.now() - t) } return [e, u] } catch (e) { return null } }
      const s = this.yad.map(olc), ilk = await Promise.any(s.map(x => x.then(v => v || Promise.reject()))).catch(() => null); if (ilk) await Promise.race([Promise.all(s), bek(600)])
      const h = ilk ? (await Promise.all(s.map(x => Promise.race([x, bek(0)])))).filter(Boolean).sort((a, b) => a[0] - b[0]) : []; this.araniyor = false
      if (h.length && !this.kapali) { if (this.yurl !== h[0][1]) { this.yurl = h[0][1]; this.kanalAc() } this.yAn = Date.now(); this.olay.yerel && this.olay.yerel(true) } else { this.yurl = ''; this.olay.yerel && this.olay.yerel(false) }
      if (this.yeniden) { this.yeniden = false; this.yerelAra() }
    }
    async yYolla(u, canli) {      // en çok 3 istek yolda; kare beklemez, sıradaki en yeni kare gider
      if (u) { if (canli) this.yson = u; else { this.yk.push(u); if (this.yk.length > 60) this.yk.shift() } }
      if (this.uc >= 3 || !this.yurl) return; const l = this.yk.splice(0, 20); if (this.yson) l.push(this.yson); this.yson = null; if (!l.length) return
      this.uc++; try { const c = await this.yPost(this.yurl, l, 1500); this.yAn = Date.now(); for (const x of boz(c)) this.geldi(x, 'yerel') } catch (e) {} this.uc--
      if (this.yson || this.yk.length) this.yYolla(null)
    }
    async yerelAl(b) {      // bilgisayar: istekteki paketleri işler, bekleyenleri cevapla geri verir. Hiçbiri açılmazsa null: yabancı
      let iyi = 0; for (const x of boz(new Uint8Array(b))) if (await this.geldi(x, 'yerel')) iyi++
      if (!iyi) return null; this.yAn = Date.now(); return kat(this.yk.splice(0, 40))
    }
    async kanalAc() {
      const R = kok.RTCPeerConnection || globalThis.RTCPeerConnection; if (!R) return
      try {
        this.kacAn = Date.now(); if (this.rtc) this.rtc.close(); this.kanAn = 0; const c = this.rtc = new R({ iceServers: [] }), k = c.createDataChannel('k', { ordered: false, maxRetransmits: 0 }); this.kanalBagla(k)
        await c.setLocalDescription(await c.createOffer()); await this.buzBit(c); if (this.rtc === c) this.json({ of: c.localDescription.sdp })
      } catch (e) {}
    }
    buzBit(c) { return Promise.race([bek(1500), new Promise(r => { if (c.iceGatheringState === 'complete') r(); else c.addEventListener('icegatheringstatechange', () => c.iceGatheringState === 'complete' && r()) })]) }
    kanalBagla(k) { k.binaryType = 'arraybuffer'; this.kan = k; k.onmessage = e => { this.kanAn = Date.now(); this.geldi(e.data, 'yerel') } }
    async kanalMesaj(j) {
      const R = kok.RTCPeerConnection || globalThis.RTCPeerConnection
      try {
        if (j.of && this.pc) { if (this.rtc) this.rtc.close(); const c = this.rtc = new R({ iceServers: [] }); c.ondatachannel = e => this.kanalBagla(e.channel); await c.setRemoteDescription({ type: 'offer', sdp: j.of }); await c.setLocalDescription(await c.createAnswer()); await this.buzBit(c); if (this.rtc === c) this.json({ an: c.localDescription.sdp }) }
        else if (j.an && !this.pc && this.rtc) {      // yalnız seçilen yolun adresi kalsın: kablo takılıyken kanal Wi-Fi'ye kaymasın
          const ip = this.yurl.slice(7).split(':')[0], l = j.an.split('\r\n'), var_ = l.some(x => x.startsWith('a=candidate:') && x.includes(' ' + ip + ' ')); await this.rtc.setRemoteDescription({ type: 'answer', sdp: l.filter(x => !x.startsWith('a=candidate:') || !var_ || x.includes(' ' + ip + ' ')).join('\r\n') })
        }
      } catch (e) {}
    }
    get kanalVar() { return !!this.kan && this.kan.readyState === 'open' && Date.now() - this.kanAn < 2500 }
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
      if (this.kan && this.kan.readyState === 'open') this.sifrele(this.jb({ kp: 1 })).then(u => { try { this.kan.send(u) } catch (e) {} })      // kanal gerçekten taşıyor mu
      if (!this.pc && this.yad.length && !this.yerelMi && Date.now() - (this.arAn || 0) > 6000) this.yerelAra()
      if (!this.pc && this.yerelMi && this.yurl && !this.kanalVar && Date.now() - (this.kacAn || 0) > 8000) this.kanalAc()      // hızlı kanal açılmadıysa ya da düştüyse yeniden
      if (this.pc && canli && !this.yerelMi && this.olay.yerelBilgi && ++this.ys % 4 === 1) { const b = this.olay.yerelBilgi(); if (b) this.json(b) }
    }
    async geldi(d, yol, m) {
      try {
        const u = d instanceof ArrayBuffer ? new Uint8Array(d) : ArrayBuffer.isView(d) ? new Uint8Array(d.buffer, d.byteOffset, d.byteLength) : new Uint8Array(await d.arrayBuffer())
        const a = new Uint8Array(await crypto.subtle.decrypt({ name: 'AES-GCM', iv: u.slice(0, 12) }, this.key, u.slice(12)))
        this.son = Date.now(); this.gelenYol = yol; if (m) m.duy = this.son
        if (a[0] === 1) { const v = new DataView(a.buffer, 1), t = v.getFloat64(0), g = v.getFloat32(8), p = new Float32Array(66); for (let i = 0; i < 66; i++) p[i] = v.getFloat32(12 + i * 4); this.olay.kare && this.olay.kare(t, p, g) }
        else {
          const j = JSON.parse(dec.decode(a.subarray(1)))
          if (j.kp || j.yok) { /* yoklama */ } else if (j.of || j.an) this.kanalMesaj(j); else if (j.yad) this.yerelKoy(j.yad, j.yp)
          else if (j.ping !== undefined) this.json({ pong: j.ping }, false, m); else if (j.pong !== undefined) this.olay.gecikme && this.olay.gecikme(performance.now() - j.pong)
          else this.olay.mesaj && this.olay.mesaj(j)
        }
        if (!this.yol) this.bak()
        return true
      } catch (e) { return false /* bize ait olmayan ya da bozuk paket */ }
    }
    async sifrele(a) {
      const iv = crypto.getRandomValues(new Uint8Array(12)), s = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, this.key, a)), u = new Uint8Array(12 + s.length)
      u.set(iv); u.set(s, 12); return u
    }
    async yolla(a, canli, ozel) {
      const u = await this.sifrele(a)
      if (this.yerelMi) {
        if (canli && this.kanalVar) { if (this.kan.bufferedAmount < 1500) try { this.kan.send(u) } catch (e) {} return }
        if (this.pc && this.kanalVar && u.length < 1100) { try { this.kan.send(u) } catch (e) {} if (ozel) return }      // telefon kareleri kanaldan yollarken isteği seyrektir: yazılar beklemesin, kayba karşı istekle de gider
        if (this.pc) { this.yk.push(u); if (this.yk.length > 60) this.yk.shift() } else this.yYolla(u, canli)
        return
      }
      if (this.aciksa) { const dc = this.p2p.dataChannel; if (a[0] === 1 && dc && dc.bufferedAmount > 3000) return; try { this.p2p.send(u.buffer) } catch (e) {} return }
      const v = kok.Buffer ? kok.Buffer.from(u) : u, an = Date.now(), bagli = this.mq.filter(x => x.connected), yay = x => x.publish(this.ver, v, { qos: 0 })
      if (ozel === 'hepsi') { bagli.forEach(yay); return }      // yoklama bütün aktarıcılardan gider: iki taraf da hangisinin açık olduğunu öğrenir
      const m = (ozel && ozel.connected && ozel) || bagli.find(x => an - x.duy < 4000) || bagli[0]; if (!m) return
      if (canli) { const st = m.stream && m.stream.socket; if (st && st.bufferedAmount > 2500) return; if (an - m.gon < m.ara) return; m.gon = an }      // hat tıkalıysa eski kare birikmez, atılır
      yay(m)
    }
    kare(t, p, g) { const b = new Uint8Array(1 + 12 + 264), v = new DataView(b.buffer, 1); b[0] = 1; v.setFloat64(0, t); v.setFloat32(8, g); for (let i = 0; i < 66; i++) v.setFloat32(12 + i * 4, p[i]); return this.yolla(b, true) }
    akis(o) { const dc = this.aciksa && this.p2p.dataChannel; if (dc && dc.bufferedAmount > 6000) return; return this.json(o, true) } // canlı veri: hat tıkalıysa eski kare atılır
    jb(o) { const j = enc.encode(JSON.stringify(o)), b = new Uint8Array(1 + j.length); b[0] = 2; b.set(j, 1); return b }
    json(o, canli, ozel) { return this.yolla(this.jb(o), canli, ozel) }
  }
  kok.Hat = Hat
})(typeof window !== 'undefined' ? window : globalThis)
