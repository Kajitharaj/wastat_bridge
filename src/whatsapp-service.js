// src/whatsapp-service.js
// Compatible with @whiskeysockets/baileys v7

const {
    default: makeWASocket,
    useMultiFileAuthState,
    DisconnectReason,
    fetchLatestBaileysVersion,
    makeCacheableSignalKeyStore,
    Browsers,
} = require('@whiskeysockets/baileys')
const QRCode = require('qrcode')
const path = require('path')
const logger = require('./logger')
const presenceStore = require('./presence-storage')

const P = require('pino')({ level: 'silent' })

const STATE = {
    DISCONNECTED: 'disconnected',
    CONNECTING: 'connecting',
    QR_PENDING: 'qr_pending',
    CONNECTED: 'connected',
    RECONNECTING: 'reconnecting',
}

const LID_CORRELATION_WINDOW_MS = 3000
const PENDING_LID_TTL_MS = 60_000
const MAX_PENDING_LID_EVENTS = 200

class WhatsAppService {
    constructor(wsManager) {
        this.ws = wsManager
        this.sock = null
        this.state = STATE.DISCONNECTED
        this.authDir = path.resolve(process.env.AUTH_DIR || './auth_info')

        this.subscriptions = new Map()   // phoneJid / bare-digits → contactId
        this.lidMap = new Map()   // @lid → contactId
        this.allLidToPhone = new Map()   // @lid → phoneJid
        this.pendingLidEvents = []        // { jid, presence, queuedAt }

        this._correlationWindows = new Map()  // phoneJid → { contactId, expiresAt }
        this._currentQR = null

        this._reconnectAttempts = 0
        this._reconnectTimer = null
        this._maxReconnectDelay = 120_000
    }

    // ── Public API ─────────────────────────────────────────
    async connect() {
        if (this.state === STATE.CONNECTED || this.state === STATE.CONNECTING) return
        this.state = STATE.CONNECTING
        logger.info('Connecting to WhatsApp Web...')
        await presenceStore.init()
        await this._createSocket()
    }

    async subscribe(jid, contactId = null) {
        const normJid = this._normaliseJid(jid)
        const bareJid = this._bareDigits(jid)

        this.subscriptions.set(normJid, contactId)
        this.subscriptions.set(bareJid, contactId)
        logger.info({ normJid, contactId }, 'Subscription registered')

        if (this.state !== STATE.CONNECTED || !this.sock) {
            logger.info({ normJid }, 'Queued — not connected yet')
            return
        }

        this._openCorrelationWindow(normJid, contactId)
        await this._subscribePresence(normJid)
        this._linkLidForPhone(normJid, contactId)
        this._drainPendingForPhone(normJid, contactId)
    }

    unsubscribe(jid) {
        const normJid = this._normaliseJid(jid)
        this.subscriptions.delete(normJid)
        this.subscriptions.delete(this._bareDigits(jid))
        this._correlationWindows.delete(normJid)
        logger.info({ normJid }, 'Unsubscribed')
    }

    async logout() {
        try { await this.sock?.logout() } catch { }
        this.state = STATE.DISCONNECTED
        this.lidMap.clear()
        this.allLidToPhone.clear()
        this.pendingLidEvents = []
        this._correlationWindows.clear()
        this._currentQR = null
        this.ws.broadcastAuthLogout()
    }

    getTrackedContactsWithIds() {
        // Returns array of { jid, phone, contactId } for all tracked contacts
        const contacts = []
        const seen = new Set()   // avoid duplicates

        for (const [key, contactId] of this.subscriptions.entries()) {
            if (key.includes('@s.whatsapp.net') && !seen.has(key)) {
                seen.add(key)
                const phone = key.split('@')[0]   // extract phone number from JID
                contacts.push({ jid: key, phone, contactId })
            }
        }

        return contacts
    }

    getStatus() {
        const trackedContacts = [...new Set(
            [...this.subscriptions.keys()].filter(k => k.includes('@s.whatsapp.net'))
        )]
        const lidEntries = [...this.lidMap.entries()].slice(0, 50)
        return {
            state: this.state,
            trackedContacts,
            lidMappings: Object.fromEntries(lidEntries),
            lidMappingCount: this.lidMap.size,
            allLidCount: this.allLidToPhone.size,
            pendingLids: this.pendingLidEvents.length,
            reconnectAttempts: this._reconnectAttempts,
        }
    }

    get currentQR() { return this._currentQR }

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
                browser: Browsers.macOS('WaStat Bridge'),
                syncFullHistory: false,
                generateHighQualityLinkPreview: false,
            })

            this._bindEvents(this.sock, saveCreds)
        } catch (err) {
            logger.error({ err: err.message }, 'Failed to create socket')
            this._scheduleReconnect()
        }
    }

    // ── Event binding ──────────────────────────────────────
    _bindEvents(sock, saveCreds) {
        sock.ev.on('creds.update', saveCreds)

        sock.ev.on('connection.update', async (update) => {
            const { connection, lastDisconnect, qr } = update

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
                    this._currentQR = qrBase64
                    this.ws.broadcastQR(qrBase64)
                } catch (err) {
                    logger.error({ err: err.message }, 'Failed to encode QR')
                }
            }

            if (connection === 'open') {
                this.state = STATE.CONNECTED
                this._reconnectAttempts = 0
                this._currentQR = null
                const phoneNumber = sock.user?.id?.split(':')[0] || 'Unknown'
                logger.info({ phoneNumber }, '✅ WhatsApp Web connected!')
                this.ws.broadcastAuthSuccess(phoneNumber)
                await this._resubscribeAll()
            }

            if (connection === 'close') {
                const statusCode = lastDisconnect?.error?.output?.statusCode
                const reason = DisconnectReason[statusCode] || statusCode
                logger.warn({ reason, statusCode }, 'WhatsApp connection closed')

                if (statusCode === DisconnectReason.loggedOut) {
                    logger.warn('Logged out — delete auth_info/ folder and restart')
                    this.state = STATE.DISCONNECTED
                    this.ws.broadcastAuthLogout()
                    return
                }

                this.state = STATE.RECONNECTING
                this._scheduleReconnect()
            }
        })

        sock.ev.on('presence.update', ({ id: jid, presences }) => {
            logger.info({ jid, presences }, 'RAW presence event')

            const presence = presences[jid]
            if (!presence) {
                logger.warn({ jid }, 'Empty presence payload — skipping')
                return
            }

            if (jid.includes('@lid') && !this.lidMap.has(jid)) {
                const now = Date.now()
                for (const [phoneJid, win] of this._correlationWindows) {
                    if (now < win.expiresAt) {
                        logger.info({ lid: jid, phoneJid, contactId: win.contactId }, '✅ LID learned via correlation window')
                        this.lidMap.set(jid, win.contactId)
                        this.allLidToPhone.set(jid, phoneJid)
                        this._correlationWindows.delete(phoneJid)
                        break
                    }
                }
            }

            const contactId = this._resolveContactId(jid)

            if (contactId === undefined) {
                if (jid.includes('@lid')) {
                    logger.warn({ jid }, '@lid still unresolved — parking')
                    this._evictStalePending()
                    if (this.pendingLidEvents.length < MAX_PENDING_LID_EVENTS) {
                        this.pendingLidEvents.push({ jid, presence, queuedAt: Date.now() })
                    } else {
                        logger.warn({ jid }, 'Pending LID queue full — dropping event')
                    }
                } else {
                    logger.info({ jid }, 'Untracked phone JID — ignoring')
                }
                return
            }

            this._handlePresence(jid, presence, contactId)
        })

        sock.ev.on('contacts.upsert', (contacts) => {
            let withLid = 0
            for (const contact of contacts) {
                if (!contact.id) continue
                const phoneJid = contact.id
                const lid = contact.lid
                if (lid) {
                    this.allLidToPhone.set(lid, phoneJid)
                    withLid++
                    const cid =
                        this.subscriptions.get(phoneJid) ??
                        this.subscriptions.get(this._bareDigits(phoneJid))
                    if (cid !== undefined) {
                        this.lidMap.set(lid, cid)
                        logger.info({ lid, phoneJid, cid }, '✅ LID mapped — contacts.upsert')
                    }
                }
            }
            logger.info({ total: contacts.length, withLid, allLidIndex: this.allLidToPhone.size }, 'contacts.upsert processed')
            this._relinkAllTracked()
            this._drainAllPending()
        })

        sock.ev.on('contacts.update', (updates) => {
            for (const contact of updates) {
                if (!contact.id || !contact.lid) continue
                this.allLidToPhone.set(contact.lid, contact.id)
                const cid =
                    this.subscriptions.get(contact.id) ??
                    this.subscriptions.get(this._bareDigits(contact.id))
                if (cid !== undefined) this.lidMap.set(contact.lid, cid)
            }
            this._drainAllPending()
        })

        sock.ev.on('messages.upsert', () => { })
    }

    // ── Presence handling ──────────────────────────────────
    //
    // Every resolved presence event is:
    //   1. Persisted to disk (all statuses — available, unavailable, composing…)
    //   2. Broadcast via WebSocket ONLY when the contact comes online.
    //      Offline/typing/composing events are stored silently; Flutter retrieves
    //      full history via GET /history/:contactId.
    //
    async _handlePresence(jid, presence, contactId) {
        const status = presence.lastKnownPresence
        const lastSeen = presence.lastSeen ? presence.lastSeen * 1000 : null
        const ts = Date.now()

        // 1. Persist every event — appendPresence returns false if it was a
        //    duplicate (same status within 30 s) and skips the write.
        const stored = await presenceStore.appendPresence(contactId, { jid, status, lastSeen, ts })

        // 2. Broadcast ALL presence events via WebSocket.
        //
        // Previously only 'available' events were broadcast to save battery.
        // That is no longer necessary: the Flutter WebSocket is only connected
        // while the app is in the foreground (BridgeService.onAppBackground()
        // disconnects it). Background delivery is handled by WorkManager polling
        // /history/bulk every 15 minutes. So when the socket IS open the app is
        // actively in use, and sending every status transition (available,
        // unavailable, composing…) gives the UI full real-time fidelity at zero
        // extra battery cost.
        const isOnline = status === 'available'
        logger.info({ jid, status, isOnline, contactId, stored }, '📡 Broadcasting presence to Flutter')
        this.ws.broadcastPresence({ jid, status, lastSeen, contactId, ts })
    }

    // ── Correlation window ─────────────────────────────────
    _openCorrelationWindow(phoneJid, contactId) {
        this._correlationWindows.set(phoneJid, {
            contactId,
            expiresAt: Date.now() + LID_CORRELATION_WINDOW_MS,
        })
        logger.info({ phoneJid, windowMs: LID_CORRELATION_WINDOW_MS }, 'Correlation window opened')
        setTimeout(() => {
            const win = this._correlationWindows.get(phoneJid)
            if (win && Date.now() >= win.expiresAt) {
                this._correlationWindows.delete(phoneJid)
            }
        }, LID_CORRELATION_WINDOW_MS)
    }

    // ── Resolve contactId from any JID format ─────────────
    _resolveContactId(jid) {
        const direct =
            this.subscriptions.get(jid) ??
            this.subscriptions.get(this._bareDigits(jid)) ??
            this.subscriptions.get(this._normaliseJid(jid))
        if (direct !== undefined) return direct

        const fromLid = this.lidMap.get(jid)
        if (fromLid !== undefined) return fromLid

        if (jid.includes('@lid')) {
            const phoneJid = this.allLidToPhone.get(jid)
            if (phoneJid) {
                const cid =
                    this.subscriptions.get(phoneJid) ??
                    this.subscriptions.get(this._bareDigits(phoneJid))
                if (cid !== undefined) {
                    this.lidMap.set(jid, cid)
                    logger.info({ jid, phoneJid, cid }, '✅ LID resolved via reverse lookup')
                    return cid
                }
            }
        }
        return undefined
    }

    _relinkAllTracked() {
        const uniqueJids = [...new Set(
            [...this.subscriptions.keys()].filter(k => k.includes('@s.whatsapp.net'))
        )]
        for (const normJid of uniqueJids) {
            this._linkLidForPhone(normJid, this.subscriptions.get(normJid))
        }
    }

    _linkLidForPhone(normJid, contactId) {
        const barePhone = this._bareDigits(normJid)
        for (const [lid, phoneJid] of this.allLidToPhone) {
            if (phoneJid === normJid || this._bareDigits(phoneJid) === barePhone) {
                this.lidMap.set(lid, contactId)
                logger.info({ lid, normJid }, '✅ LID pre-linked from index')
                return
            }
        }
    }

    _drainPendingForPhone(normJid, contactId) {
        if (this.pendingLidEvents.length === 0) return
        const barePhone = this._bareDigits(normJid)
        const remaining = []
        for (const pending of this.pendingLidEvents) {
            const phoneJid = this.allLidToPhone.get(pending.jid)
            if (phoneJid && (phoneJid === normJid || this._bareDigits(phoneJid) === barePhone)) {
                logger.info({ lid: pending.jid }, '✅ Drained pending event')
                this.lidMap.set(pending.jid, contactId)
                this._handlePresence(pending.jid, pending.presence, contactId)
            } else {
                remaining.push(pending)
            }
        }
        this.pendingLidEvents = remaining
    }

    _drainAllPending() {
        if (this.pendingLidEvents.length === 0) return
        const remaining = []
        for (const pending of this.pendingLidEvents) {
            const contactId = this._resolveContactId(pending.jid)
            if (contactId !== undefined) {
                logger.info({ lid: pending.jid }, '✅ Drained pending event')
                this._handlePresence(pending.jid, pending.presence, contactId)
            } else {
                remaining.push(pending)
            }
        }
        this.pendingLidEvents = remaining
    }

    _evictStalePending() {
        if (this.pendingLidEvents.length === 0) return
        const cutoff = Date.now() - PENDING_LID_TTL_MS
        const before = this.pendingLidEvents.length
        this.pendingLidEvents = this.pendingLidEvents.filter(p => p.queuedAt > cutoff)
        const evicted = before - this.pendingLidEvents.length
        if (evicted > 0) logger.info({ evicted }, 'Evicted stale pending LID events')
    }

    async _subscribePresence(jid) {
        try {
            await this.sock.presenceSubscribe(jid)
            logger.info({ jid }, 'presenceSubscribe() OK')
        } catch (err) {
            logger.warn({ jid, err: err.message }, 'presenceSubscribe() failed')
        }
    }

    async _resubscribeAll() {
        const uniqueJids = [...new Set(
            [...this.subscriptions.keys()].filter(k => k.includes('@s.whatsapp.net'))
        )]
        if (uniqueJids.length === 0) {
            logger.info('No contacts to resubscribe')
            return
        }
        logger.info({ count: uniqueJids.length }, 'Resubscribing all contacts')
        for (const jid of uniqueJids) {
            const contactId = this.subscriptions.get(jid)
            this._openCorrelationWindow(jid, contactId)
            await this._subscribePresence(jid)
            this._linkLidForPhone(jid, contactId)
            await new Promise(r => setTimeout(r, 500))
        }
    }

    _normaliseJid(input) {
        if (input.includes('@')) return input
        return `${input.replace(/\D/g, '')}@s.whatsapp.net`
    }

    _bareDigits(input) {
        return input.replace(/\D/g, '')
    }

    _scheduleReconnect() {
        if (this._reconnectTimer) return
        const delay = Math.min(
            1000 * Math.pow(2, this._reconnectAttempts),
            this._maxReconnectDelay
        )
        this._reconnectAttempts++
        logger.info({ attempt: this._reconnectAttempts, delaySeconds: Math.round(delay / 1000) }, 'Scheduling reconnect...')
        this._reconnectTimer = setTimeout(async () => {
            this._reconnectTimer = null
            await this._createSocket()
        }, delay)
    }
}

module.exports = { WhatsAppService, STATE }