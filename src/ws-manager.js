// src/ws-manager.js
//
// Manages all WebSocket connections from Flutter clients.
// Broadcasts presence events and QR codes in real-time.

const { WebSocketServer, WebSocket } = require('ws')
const logger = require('./logger')

const MSG_TYPE = {
    // Outbound (Bridge → Flutter)
    QR_CODE: 'qr_code',
    AUTH_SUCCESS: 'auth_success',
    AUTH_LOGOUT: 'auth_logout',
    PRESENCE: 'presence',
    SUBSCRIBED: 'subscribed',
    ERROR: 'error',
    PONG: 'pong',
    BRIDGE_STATUS: 'bridge_status',
    CONTACTS_STATE: 'contacts_state',

    // Inbound (Flutter → Bridge)
    SUBSCRIBE: 'subscribe',
    UNSUBSCRIBE: 'unsubscribe',
    PING: 'ping',
    GET_STATUS: 'get_status',
}

class WsManager {
    constructor() {
        this.wss = null
        this.clients = new Map()        // clientId → { ws, subscribedJids }
        this.onSubscribeRequest = null
        this.onUnsubscribeRequest = null
        this._heartbeatInterval = null
        this._waConnected = false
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
                connected: this._waConnected,
                trackedCount: this._getTrackedCount(),
            })
        })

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
                // Store the normalised phone JID so we know this client cares about it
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
                    connected: this._waConnected,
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

    // ── KEY FIX ───────────────────────────────────────────
    // Previous code filtered by subscribedJids.has(jid), but jid is now
    // a @lid value while subscribedJids stores phone JIDs — they never match.
    //
    // The correct approach: broadcast to ALL connected clients.
    // Filtering is unnecessary here because:
    //  1. The bridge already resolved which contactId this presence belongs to
    //  2. Flutter filters by contactId on its side
    //  3. A client only connects if it belongs to this bridge instance
    broadcastPresence({ jid, status, lastSeen, contactId }) {
        const payload = {
            jid,
            phone: jid.split('@')[0],   // digits part (may be LID digits — that's OK, contactId is the real key)
            status,
            isOnline: status === 'available',
            lastSeen,
            contactId,
            ts: Date.now(),
        }

        logger.info({ jid, status, isOnline: payload.isOnline, contactId, clientCount: this.clients.size }, 'Broadcasting presence to Flutter clients')

        let sentCount = 0
        for (const [clientId, client] of this.clients) {
            if (client.ws.readyState === WebSocket.OPEN) {
                this._sendTo(clientId, MSG_TYPE.PRESENCE, payload)
                sentCount++
            }
        }

        logger.info({ sentCount }, 'Presence broadcast complete')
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
                try { client.ws.send(msg) } catch { }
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