// src/ws-manager.js
//
// Manages all WebSocket connections from Flutter clients.
// Broadcasts presence events and QR codes in real-time.

const { WebSocketServer, WebSocket } = require('ws')
const logger = require('./logger')

const MSG_TYPE = {
  // Outbound (Bridge → Flutter)
  QR_CODE:        'qr_code',        // QR code image (base64) for pairing
  AUTH_SUCCESS:   'auth_success',   // WhatsApp connected successfully
  AUTH_LOGOUT:    'auth_logout',    // Session ended
  PRESENCE:       'presence',       // Contact status change
  SUBSCRIBED:     'subscribed',     // Confirmed subscription to a JID
  ERROR:          'error',          // Error message
  PONG:           'pong',           // Heartbeat reply
  BRIDGE_STATUS:  'bridge_status',  // Current bridge connection state
  CONTACTS_STATE: 'contacts_state', // All currently tracked contacts

  // Inbound (Flutter → Bridge)
  SUBSCRIBE:      'subscribe',      // Track a phone number
  UNSUBSCRIBE:    'unsubscribe',    // Stop tracking a phone number
  PING:           'ping',           // Heartbeat
  GET_STATUS:     'get_status',     // Request current bridge state
}

class WsManager {
  constructor() {
    this.wss = null
    this.clients = new Map()  // clientId → { ws, subscribedJids }
    this.onSubscribeRequest = null   // callback set by WhatsAppService
    this.onUnsubscribeRequest = null
    this._heartbeatInterval = null
  }

  // ── Start WebSocket server ─────────────────────────────
  start(port) {
    this.wss = new WebSocketServer({ port })

    this.wss.on('connection', (ws, req) => {
      const ip = req.socket.remoteAddress
      const clientId = `client_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`
      logger.info({ clientId, ip }, 'Flutter client connected')

      this.clients.set(clientId, { ws, subscribedJids: new Set() })

      ws.on('message', (raw) => this._handleMessage(clientId, raw))
      ws.on('close', () => this._handleClose(clientId))
      ws.on('error', (err) => logger.warn({ clientId, err: err.message }, 'WS client error'))

      // Send current bridge status immediately on connect
      this._sendTo(clientId, MSG_TYPE.BRIDGE_STATUS, {
        connected: this._waConnected || false,
        trackedCount: this._getTrackedCount(),
      })
    })

    // Heartbeat — ping all clients every N seconds
    const interval = parseInt(process.env.WS_HEARTBEAT_INTERVAL || '30000')
    this._heartbeatInterval = setInterval(() => this._heartbeat(), interval)

    logger.info(`WebSocket server listening on ws://0.0.0.0:${port}`)
  }

  // ── Inbound message handler ────────────────────────────
  _handleMessage(clientId, raw) {
    let msg
    try {
      msg = JSON.parse(raw.toString())
    } catch {
      logger.warn({ clientId }, 'Received non-JSON message, ignoring')
      return
    }

    // Auth check
    if (msg.secret !== process.env.API_SECRET) {
      this._sendTo(clientId, MSG_TYPE.ERROR, { message: 'Invalid secret' })
      logger.warn({ clientId }, 'Client sent wrong secret')
      return
    }

    logger.debug({ clientId, type: msg.type }, 'WS message received')

    switch (msg.type) {
      case MSG_TYPE.SUBSCRIBE: {
        const { phone, contactId } = msg
        if (!phone) {
          this._sendTo(clientId, MSG_TYPE.ERROR, { message: 'phone is required' })
          return
        }
        const jid = this._toJid(phone)
        this.clients.get(clientId)?.subscribedJids.add(jid)
        if (this.onSubscribeRequest) {
          this.onSubscribeRequest(jid, contactId)
        }
        this._sendTo(clientId, MSG_TYPE.SUBSCRIBED, { jid, phone, contactId })
        break
      }

      case MSG_TYPE.UNSUBSCRIBE: {
        const { phone } = msg
        if (!phone) return
        const jid = this._toJid(phone)
        this.clients.get(clientId)?.subscribedJids.delete(jid)
        if (this.onUnsubscribeRequest) {
          this.onUnsubscribeRequest(jid)
        }
        break
      }

      case MSG_TYPE.PING:
        this._sendTo(clientId, MSG_TYPE.PONG, { ts: Date.now() })
        break

      case MSG_TYPE.GET_STATUS:
        this._sendTo(clientId, MSG_TYPE.BRIDGE_STATUS, {
          connected: this._waConnected || false,
          trackedCount: this._getTrackedCount(),
        })
        break

      default:
        logger.warn({ clientId, type: msg.type }, 'Unknown message type')
    }
  }

  _handleClose(clientId) {
    this.clients.delete(clientId)
    logger.info({ clientId }, 'Flutter client disconnected')
  }

  // ── Broadcast helpers ──────────────────────────────────
  broadcastQR(qrBase64) {
    this._broadcast(MSG_TYPE.QR_CODE, { qr: qrBase64 })
    logger.info('QR code broadcasted to all clients')
  }

  broadcastAuthSuccess(phoneNumber) {
    this._waConnected = true
    this._broadcast(MSG_TYPE.AUTH_SUCCESS, { phoneNumber })
    logger.info({ phoneNumber }, 'Auth success broadcasted')
  }

  broadcastAuthLogout() {
    this._waConnected = false
    this._broadcast(MSG_TYPE.AUTH_LOGOUT, {})
  }

  broadcastPresence({ jid, status, lastSeen, contactId }) {
    // Only send to clients that subscribed to this JID
    for (const [clientId, client] of this.clients) {
      if (client.subscribedJids.has(jid) || client.subscribedJids.size === 0) {
        this._sendTo(clientId, MSG_TYPE.PRESENCE, {
          jid,
          phone: jid.split('@')[0],
          status,        // 'available' | 'unavailable' | 'composing' | 'recording'
          isOnline: status === 'available',
          lastSeen,      // unix timestamp (ms) or null
          contactId,
          ts: Date.now(),
        })
      }
    }
  }

  broadcastError(message) {
    this._broadcast(MSG_TYPE.ERROR, { message })
  }

  // ── Internal helpers ───────────────────────────────────
  _sendTo(clientId, type, payload) {
    const client = this.clients.get(clientId)
    if (!client || client.ws.readyState !== WebSocket.OPEN) return
    try {
      client.ws.send(JSON.stringify({ type, ...payload }))
    } catch (err) {
      logger.warn({ clientId, err: err.message }, 'Failed to send WS message')
    }
  }

  _broadcast(type, payload) {
    const msg = JSON.stringify({ type, ...payload })
    for (const [, client] of this.clients) {
      if (client.ws.readyState === WebSocket.OPEN) {
        try { client.ws.send(msg) } catch {}
      }
    }
  }

  _heartbeat() {
    for (const [clientId, client] of this.clients) {
      if (client.ws.readyState === WebSocket.OPEN) {
        this._sendTo(clientId, MSG_TYPE.PONG, { ts: Date.now() })
      } else {
        this.clients.delete(clientId)
      }
    }
  }

  _toJid(phone) {
    // Strip everything except digits and leading +
    const digits = phone.replace(/\D/g, '')
    return `${digits}@s.whatsapp.net`
  }

  _getTrackedCount() {
    const jids = new Set()
    for (const [, client] of this.clients) {
      for (const jid of client.subscribedJids) jids.add(jid)
    }
    return jids.size
  }

  get connectedClients() {
    return this.clients.size
  }

  stop() {
    if (this._heartbeatInterval) clearInterval(this._heartbeatInterval)
    this.wss?.close()
  }
}

module.exports = { WsManager, MSG_TYPE }
