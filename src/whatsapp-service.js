// src/whatsapp-service.js
//
// Core WhatsApp Web connection via Baileys.
// Handles: QR auth, session restore, presence subscriptions,
//          reconnection with exponential backoff.

const {
    default: makeWASocket,
    useMultiFileAuthState,
    DisconnectReason,
    fetchLatestBaileysVersion,
    makeCacheableSignalKeyStore,
    isJidUser,
} = require('@whiskeysockets/baileys')
const QRCode = require('qrcode')
const path = require('path')
const logger = require('./logger')

// Suppress Baileys' own verbose logging
const P = require('pino')({ level: 'silent' })

const STATE = {
    DISCONNECTED: 'disconnected',
    CONNECTING: 'connecting',
    QR_PENDING: 'qr_pending',
    CONNECTED: 'connected',
    RECONNECTING: 'reconnecting',
}

class WhatsAppService {
    constructor(wsManager) {
        this.ws = wsManager
        this.sock = null
        this.state = STATE.DISCONNECTED
        this.authDir = path.resolve(process.env.AUTH_DIR || './auth_info')

        // JID → contactId mapping (set by subscribe calls)
        this.subscriptions = new Map()

        // Reconnect state
        this._reconnectAttempts = 0
        this._reconnectTimer = null
        this._maxReconnectDelay = 120_000  // 2 minutes max
    }

    // ── Public API ─────────────────────────────────────────
    async connect() {
        if (this.state === STATE.CONNECTED || this.state === STATE.CONNECTING) return
        this.state = STATE.CONNECTING
        logger.info('Connecting to WhatsApp Web...')
        await this._createSocket()
    }

    async subscribe(jid, contactId = null) {
        this.subscriptions.set(jid, contactId)
        if (this.state !== STATE.CONNECTED || !this.sock) {
            logger.info({ jid }, 'Queued subscription (not yet connected)')
            return
        }
        await this._subscribePresence(jid)
    }

    unsubscribe(jid) {
        this.subscriptions.delete(jid)
        logger.info({ jid }, 'Unsubscribed from presence')
    }

    async logout() {
        try {
            await this.sock?.logout()
        } catch { }
        this.state = STATE.DISCONNECTED
        this.ws.broadcastAuthLogout()
    }

    getStatus() {
        return {
            state: this.state,
            subscriptions: this.subscriptions.size,
            reconnectAttempts: this._reconnectAttempts,
        }
    }

    // ── Socket creation ────────────────────────────────────
    async _createSocket() {
        try {
            const { version } = await fetchLatestBaileysVersion()
            logger.info({ version: version.join('.') }, 'Using Baileys version')

            const { state, saveCreds } = await useMultiFileAuthState(this.authDir)

            this.sock = makeWASocket({
                version,
                logger: P,
                auth: {
                    creds: state.creds,
                    keys: makeCacheableSignalKeyStore(state.keys, P),
                },
                printQRInTerminal: false,   // We handle QR ourselves
                browser: ['WaStat Bridge', 'Chrome', '120.0.0'],
                syncFullHistory: false,
                generateHighQualityLinkPreview: false,
                // Presence subscription requires this
                shouldIgnoreJid: jid => !isJidUser(jid),
            })

            this._bindEvents(this.sock, saveCreds)

        } catch (err) {
            logger.error({ err: err.message }, 'Failed to create WhatsApp socket')
            this._scheduleReconnect()
        }
    }

    // ── Event binding ──────────────────────────────────────
    _bindEvents(sock, saveCreds) {
        // ── Credentials updated (save session) ──
        sock.ev.on('creds.update', saveCreds)

        // ── Connection state changes ──
        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect, qr } = update

            // New QR code generated
            if (qr) {
                this.state = STATE.QR_PENDING
                logger.info('QR code generated — waiting for scan')
                try {
                    const qrBase64 = await QRCode.toDataURL(qr, {
                        errorCorrectionLevel: 'M',
                        type: 'image/png',
                        width: 300,
                        margin: 2,
                    })
                    this.ws.broadcastQR(qrBase64)
                } catch (err) {
                    logger.error({ err: err.message }, 'Failed to generate QR image')
                }
            }

            if (connection === 'open') { 11
                this.state = STATE.CONNECTED
                this._reconnectAttempts = 0
                const phoneNumber = sock.user?.id?.split(':')[0] || 'Unknown'
                logger.info({ phoneNumber }, '✅ WhatsApp Web connected!')
                this.ws.broadcastAuthSuccess(phoneNumber)

                // Restore all subscriptions after reconnect
                await this._resubscribeAll()
            }

            if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode
                const reason = DisconnectReason[statusCode] || statusCode

                logger.warn({ reason, statusCode }, 'WhatsApp connection closed')

                // 401 = logged out from phone — need fresh QR
                if (statusCode === DisconnectReason.loggedOut) {
                    logger.warn('Session logged out — need to re-scan QR')
                    this.state = STATE.DISCONNECTED
                    this.ws.broadcastAuthLogout()
                    return
                }

                // All other disconnects → try to reconnect
                this.state = STATE.RECONNECTING
                this._scheduleReconnect()
            }
        })

        // ── Presence updates ──────────────────────────────────
        // This is the core event — fires when a tracked contact
        // opens or closes WhatsApp
        sock.ev.on('presence.update', ({ id: jid, presences }) => {
            if (!this.subscriptions.has(jid)) return

            const presence = presences[jid]
            if (!presence) return

            const status = presence.lastKnownPresence  // 'available' | 'unavailable' | 'composing' | 'recording'
            const lastSeen = presence.lastSeen
                ? presence.lastSeen * 1000   // Convert to ms
                : null

            const contactId = this.subscriptions.get(jid)

            logger.info({ jid, status, lastSeen }, 'Presence update received')

            this.ws.broadcastPresence({ jid, status, lastSeen, contactId })
        })

        // ── Messages upsert (ignore content, just for keepalive) ──
        // We don't read messages — only presence
        sock.ev.on('messages.upsert', () => { })
    }

    // ── Presence subscription ──────────────────────────────
    async _subscribePresence(jid) {
        try {
            await this.sock.presenceSubscribe(jid)
            logger.info({ jid }, 'Subscribed to presence')
        } catch (err) {
            logger.warn({ jid, err: err.message }, 'Failed to subscribe to presence')
        }
    }

    async _resubscribeAll() {
        if (this.subscriptions.size === 0) return
        logger.info({ count: this.subscriptions.size }, 'Resubscribing to all tracked contacts')

        for (const jid of this.subscriptions.keys()) {
            await this._subscribePresence(jid)
            // Small delay to avoid flooding
            await new Promise(r => setTimeout(r, 200))
        }
    }

    // ── Reconnect logic with exponential backoff ───────────
    _scheduleReconnect() {
        if (this._reconnectTimer) return

        const delay = Math.min(
            1000 * Math.pow(2, this._reconnectAttempts),  // 1s, 2s, 4s, 8s...
            this._maxReconnectDelay                         // cap at 2 minutes
        )
        this._reconnectAttempts++

        logger.info(
            { attempt: this._reconnectAttempts, delaySeconds: Math.round(delay / 1000) },
            'Scheduling reconnect...'
        )

        this._reconnectTimer = setTimeout(async () => {
            this._reconnectTimer = null
            await this._createSocket()
        }, delay)
    }
}

module.exports = { WhatsAppService, STATE }
