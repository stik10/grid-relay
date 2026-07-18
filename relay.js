// ============================================================
//  GRID Manager — Servidor de Retransmissão (Relay)
//  Uma única instância na nuvem atende vários campeonatos.
//  Cada campeonato = uma "sala" identificada pelo código de convite.
//  O anfitrião (host) é a autoridade; o relay só repassa mensagens
//  entre o host e os testadores (clientes). Não guarda estado do jogo.
//
//  Protocolo (JSON por mensagem):
//   host  -> relay: { t:'host', codigo }
//   client-> relay: { t:'join', codigo, nome }
//   relay -> host:  { t:'ok-host' } | { t:'peer-join', cid, nome } | { t:'peer-left', cid } | { t:'from-peer', cid, d }
//   relay -> client:{ t:'ok-join', cid } | { t:'no-host' } | { t:'host-left' } | { t:'from-host', d }
//   host  -> relay: { t:'to', cid, d }   (cid = id do cliente, ou 'all' para todos)
//   client-> relay: { t:'to-host', d }
//   qualquer -> relay: { t:'ping' }  ->  { t:'pong' }
// ============================================================
import { WebSocketServer } from 'ws'

const PORT = process.env.PORT || 8787
const wss = new WebSocketServer({ port: PORT })

// salas: codigo -> { host: ws|null, clients: Map<cid, ws> }
const salas = new Map()
let seq = 1
const novoCid = () => 'c' + (seq++).toString(36)
const send = (ws, obj) => { try { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)) } catch {} }
const norm = (c) => String(c || '').trim().toUpperCase()

function salaDe(codigo) {
  const c = norm(codigo)
  if (!salas.has(c)) salas.set(c, { host: null, clients: new Map() })
  return salas.get(c)
}

wss.on('connection', (ws) => {
  ws.isAlive = true
  ws.on('pong', () => { ws.isAlive = true })

  ws.on('message', (raw) => {
    let m
    try { m = JSON.parse(raw.toString()) } catch { return }
    if (!m || !m.t) return

    if (m.t === 'ping') { send(ws, { t: 'pong' }); return }

    // ---- HOST registra a sala ----
    if (m.t === 'host') {
      const sala = salaDe(m.codigo)
      // se já havia um host, ele é substituído (reconexão do anfitrião)
      sala.host = ws
      ws._papel = 'host'; ws._codigo = norm(m.codigo)
      send(ws, { t: 'ok-host' })
      // avisa o host dos clientes já presentes
      for (const [cid, cli] of sala.clients) send(ws, { t: 'peer-join', cid, nome: cli._nome || '' })
      return
    }

    // ---- CLIENTE entra na sala ----
    if (m.t === 'join') {
      const sala = salaDe(m.codigo)
      const cid = novoCid()
      ws._papel = 'client'; ws._codigo = norm(m.codigo); ws._cid = cid; ws._nome = String(m.nome || '').slice(0, 40)
      sala.clients.set(cid, ws)
      send(ws, { t: 'ok-join', cid })
      if (sala.host) send(sala.host, { t: 'peer-join', cid, nome: ws._nome })
      else send(ws, { t: 'no-host' }) // anfitrião ainda não está online
      return
    }

    // ---- HOST -> CLIENTE(s) ----
    if (m.t === 'to' && ws._papel === 'host') {
      const sala = salas.get(ws._codigo); if (!sala) return
      if (m.cid === 'all') { for (const cli of sala.clients.values()) send(cli, { t: 'from-host', d: m.d }) }
      else { const cli = sala.clients.get(m.cid); if (cli) send(cli, { t: 'from-host', d: m.d }) }
      return
    }

    // ---- CLIENTE -> HOST ----
    if (m.t === 'to-host' && ws._papel === 'client') {
      const sala = salas.get(ws._codigo); if (!sala || !sala.host) { send(ws, { t: 'no-host' }); return }
      send(sala.host, { t: 'from-peer', cid: ws._cid, d: m.d })
      return
    }
  })

  ws.on('close', () => {
    const sala = ws._codigo && salas.get(ws._codigo)
    if (!sala) return
    if (ws._papel === 'host' && sala.host === ws) {
      sala.host = null
      for (const cli of sala.clients.values()) send(cli, { t: 'host-left' })
    } else if (ws._papel === 'client') {
      sala.clients.delete(ws._cid)
      if (sala.host) send(sala.host, { t: 'peer-left', cid: ws._cid })
    }
    // limpa salas vazias
    if (!sala.host && sala.clients.size === 0) salas.delete(ws._codigo)
  })
})

// Keep-alive: derruba conexões mortas a cada 30s.
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { try { ws.terminate() } catch {}; continue }
    ws.isAlive = false; try { ws.ping() } catch {}
  }
}, 30000)

console.log('GRID relay ouvindo na porta ' + PORT)
