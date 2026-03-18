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

const P = require('pino')({ level: 'silent' })

const STATE = {
    DISCONNECTED: 'disconnected',
    CONNECTING: 'connecting',
    QR_PENDING: 'qr_pending',
    CONNECTED: 'connected',
    RECONNECTING: 'reconnecting',
}

// How long (ms) to wait after presenceSubscribe() for a correlated @lid ping
const LID_CORRELATION_WINDOW_MS = 3000

class WhatsAppService {
    constructor(wsManager) {
        this.ws = wsManager
        this.sock = null
        this.state = STATE.DISCONNECTED
        this.authDir = path.resolve(process.env.AUTH_DIR || './auth_info')

        // phoneJid / bare-digits → contactId
        this.subscriptions = new Map()

        // @lid → contactId  (resolved contacts)
        this.lidMap = new Map()

        // @lid → phoneJid  (ALL contacts from contacts.upsert)
        this.allLidToPhone = new Map()

        // Pending @lid events waiting for resolution
        this.pendingLidEvents = []

        // Correlation window: while subscribing we watch for @lid pings
        // that arrive immediately after presenceSubscribe() — those pings
        // are almost always the LID for the phone we just subscribed.
        //
        // Structure: { phoneJid, contactId, expiresAt }
        this._correlationWindow = null

        this._reconnectAttempts = 0
        this._reconnectTimer = null
        this._maxReconnectDelay = 120_000
    }

    // ── Public API ─────────────────────────────────────────
    async connect() {
        if (this.state === STATE.CONNECTED || this.state === STATE.CONNECTING) return
        this.state = STATE.CONNECTING
        logger.info('Connecting to WhatsApp Web...')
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

        // Open correlation window BEFORE subscribing so we catch the
        // immediate @lid presence ping WhatsApp sends back
        this._openCorrelationWindow(normJid, contactId)

        await this._subscribePresence(normJid)

        // Also try static index in case contacts.upsert already ran
        this._linkLidForPhone(normJid, contactId)
        this._drainPendingForPhone(normJid, contactId)
    }

    unsubscribe(jid) {
        const normJid = this._normaliseJid(jid)
        this.subscriptions.delete(normJid)
        this.subscriptions.delete(this._bareDigits(jid))
        logger.info({ normJid }, 'Unsubscribed')
    }

    async logout() {
        try { await this.sock?.logout() } catch { }
        this.state = STATE.DISCONNECTED
        this.ws.broadcastAuthLogout()
    }

    getStatus() {
        return {
            state: this.state,
            trackedContacts: [...new Set(
                [...this.subscriptions.keys()].filter(k => k.includes('@s.whatsapp.net'))
            )],
            lidMappings: Object.fromEntries(this.lidMap),
            allLidCount: this.allLidToPhone.size,
            pendingLids: this.pendingLidEvents.length,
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
                browser: Browsers.ubuntu('WaStat Bridge'),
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

        // ── Connection state ─────────────────────────────────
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
                    this.ws.broadcastQR(qrBase64)
                } catch (err) {
                    logger.error({ err: err.message }, 'Failed to encode QR')
                }
            }

            if (connection === 'open') {
                this.state = STATE.CONNECTED
                this._reconnectAttempts = 0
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

        // ── Presence updates ──────────────────────────────────
        sock.ev.on('presence.update', ({ id: jid, presences }) => {
            logger.info({ jid, presences }, 'RAW presence event')

            const presence = presences[jid]
            if (!presence) {
                logger.warn({ jid }, 'Empty presence payload — skipping')
                return
            }

            // ── Correlation window check ───────────────────────
            // If a @lid arrives while the correlation window is open,
            // it's almost certainly the LID for the phone we just subscribed.
            // This is the key fix for session-restore (no contacts.upsert).
            if (jid.includes('@lid') && this._correlationWindow) {
                const win = this._correlationWindow
                if (Date.now() < win.expiresAt && !this.lidMap.has(jid)) {
                    logger.info(
                        { lid: jid, phoneJid: win.phoneJid, contactId: win.contactId },
                        '✅ LID learned via correlation window'
                    )
                    this.lidMap.set(jid, win.contactId)
                    this.allLidToPhone.set(jid, win.phoneJid)
                    this._correlationWindow = null
                }
            }

            const contactId = this._resolveContactId(jid)

            if (contactId === undefined) {
                if (jid.includes('@lid')) {
                    logger.warn({ jid }, '@lid still unresolved — parking')
                    this.pendingLidEvents.push({ jid, presence })
                    if (this.pendingLidEvents.length > 200) this.pendingLidEvents.shift()
                } else {
                    logger.info({ jid }, 'Untracked phone JID — ignoring')
                }
                return
            }

            this._forwardPresence(jid, presence, contactId)
        })

        // ── contacts.upsert ───────────────────────────────────
        // Fires with full contact list on fresh QR scan.
        // On session restore may fire with partial or no contacts.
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

    // ── Correlation window ─────────────────────────────────
    // Open a short time window right before presenceSubscribe().
    // Any @lid ping that arrives within this window is correlated
    // to the phone number we're subscribing to.
    _openCorrelationWindow(phoneJid, contactId) {
        this._correlationWindow = {
            phoneJid,
            contactId,
            expiresAt: Date.now() + LID_CORRELATION_WINDOW_MS,
        }
        logger.info({ phoneJid, windowMs: LID_CORRELATION_WINDOW_MS }, 'Correlation window opened')

        // Auto-close after the window expires
        setTimeout(() => {
            if (this._correlationWindow?.phoneJid === phoneJid) {
                this._correlationWindow = null
            }
        }, LID_CORRELATION_WINDOW_MS)
    }

    // ── Forward a presence event to Flutter ───────────────
    _forwardPresence(jid, presence, contactId) {
        const status = presence.lastKnownPresence
        const lastSeen = presence.lastSeen ? presence.lastSeen * 1000 : null
        logger.info({ jid, status, lastSeen, contactId }, '✅ Forwarding to Flutter')
        this.ws.broadcastPresence({ jid, status, lastSeen, contactId })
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

    // ── Re-link all tracked contacts after new LID data ───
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
                this._forwardPresence(pending.jid, pending.presence, contactId)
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
                this._forwardPresence(pending.jid, pending.presence, contactId)
            } else {
                remaining.push(pending)
            }
        }
        this.pendingLidEvents = remaining
    }

    // ── Presence subscription ──────────────────────────────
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
            await new Promise(r => setTimeout(r, 500))  // gap between subscriptions
        }
    }

    // ── JID helpers ────────────────────────────────────────
    _normaliseJid(input) {
        if (input.includes('@')) return input
        return `${input.replace(/\D/g, '')}@s.whatsapp.net`
    }

    _bareDigits(input) {
        return input.replace(/\D/g, '')
    }

    // ── Reconnect with exponential backoff ─────────────────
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