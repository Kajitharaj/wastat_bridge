// src/http-server.js
//
// REST API for Flutter app:
//
//  GET  /health                  → liveness probe (no auth)
//  GET  /status                  → bridge health + connection state
//  GET  /contacts                → all tracked contacts with their IDs
//  GET  /qr                      → current QR code (polling fallback)
//  POST /subscribe               → track a phone number
//  POST /unsubscribe             → stop tracking
//  POST /subscribe-bulk          → restore all tracked contacts on app startup
//  POST /logout                  → disconnect WhatsApp session
//
//  GET  /history/:contactId      → last 3 days of presence events for one contact
//  POST /history/bulk            → last 3 days for multiple contacts at once

const express = require('express')
const cors = require('cors')
const helmet = require('helmet')
const rateLimit = require('express-rate-limit')
const logger = require('./logger')
const presenceStore = require('./presence-storage')

function createHttpServer(whatsappService, wsManager) {
    const app = express()

    // ── Middleware ───────────────────────────────────────────
    app.use(helmet())
    app.use(cors())
    app.use(express.json())

    // Rate limiting — 100 requests per 15 min per IP
    app.use(rateLimit({
        windowMs: 15 * 60 * 1000,
        max: 100,
        message: { error: 'Too many requests' },
    }))

    // ── Request logger (all routes) ──────────────────────────
    app.use((req, res, next) => {
        const start = Date.now()
        res.on('finish', () => {
            const ms = Date.now() - start
            const level = res.statusCode >= 500 ? 'error'
                : res.statusCode >= 400 ? 'warn'
                    : 'info'
            logger[level](
                {
                    method: req.method,
                    path: req.path,
                    status: res.statusCode,
                    durationMs: ms,
                    ip: req.ip,
                },
                `${req.method} ${req.path} → ${res.statusCode} (${ms}ms)`
            )
        })
        next()
    })

    // ── Auth middleware ──────────────────────────────────────
    const requireSecret = (req, res, next) => {
        const secret = req.headers['x-api-secret'] || req.body?.secret
        if (secret !== process.env.API_SECRET) {
            logger.warn({ path: req.path, ip: req.ip }, 'Unauthorized request — wrong secret')
            return res.status(401).json({ error: 'Unauthorized' })
        }
        next()
    }

    // ── Routes ───────────────────────────────────────────────

    // Health check — no auth needed
    app.get('/health', (req, res) => {
        const ts = Date.now()
        logger.info({ ts }, 'Health check OK')
        res.json({ ok: true, ts })
    })

    // Bridge + WhatsApp status
    app.get('/status', requireSecret, (req, res) => {
        const wa = whatsappService.getStatus()
        const payload = {
            bridge: {
                uptime: Math.floor(process.uptime()),
                wsClients: wsManager.connectedClients,
            },
            whatsapp: wa,
        }
        logger.info(
            { waState: wa.state, wsClients: payload.bridge.wsClients, uptime: payload.bridge.uptime },
            'GET /status → 200'
        )
        res.json(payload)
    })

    // Get all tracked contacts with their contact IDs
    app.get('/contacts', requireSecret, (req, res) => {
        const contacts = whatsappService.getTrackedContactsWithIds()
        logger.info(
            { count: contacts.length },
            `GET /contacts → 200 (${contacts.length} tracked contacts)`
        )
        res.json({ count: contacts.length, contacts })
    })

    // QR polling fallback
    app.get('/qr', requireSecret, (req, res) => {
        const qr = whatsappService.currentQR
        if (!qr) {
            logger.warn('GET /qr → 404 (no QR available)')
            return res.status(404).json({
                error: 'No QR code available',
                hint: 'Either already authenticated or QR has not been generated yet',
            })
        }
        logger.info('GET /qr → 200 (QR dispatched)')
        res.json({ qr })
    })

    // ── Presence history ─────────────────────────────────────

    /**
     * GET /history/:contactId?days=3
     *
     * Returns up to 3 days of presence events for a single contact, oldest day first.
     *
     * Response shape:
     * {
     *   contactId: "abc123",
     *   days: 3,
     *   history: [
     *     {
     *       date: "2026-03-22",
     *       events: [
     *         { jid: "...", status: "available",   lastSeen: null,          ts: 1742601600000 },
     *         { jid: "...", status: "unavailable", lastSeen: 1742601660000, ts: 1742601660000 }
     *       ]
     *     },
     *     ...
     *   ]
     * }
     */
    app.get('/history/:contactId', requireSecret, async (req, res) => {
        const { contactId } = req.params
        const days = Math.min(parseInt(req.query.days || '3', 10), 3)

        if (!contactId) {
            return res.status(400).json({ error: 'contactId is required' })
        }

        try {
            const history = await presenceStore.getHistory(contactId, days)
            const totalEvents = history.reduce((sum, d) => sum + d.events.length, 0)
            logger.info(
                { contactId, days, totalEvents },
                `GET /history/${contactId} → 200 (${totalEvents} events across ${days} days)`
            )
            res.json({ contactId, days, history })
        } catch (err) {
            logger.error({ err: err.message, contactId }, 'GET /history failed')
            res.status(500).json({ error: err.message })
        }
    })

    /**
     * POST /history/bulk
     *
     * Fetch the last 3 days of presence history for multiple contacts at once.
     *
     * Request body:  { "contactIds": ["abc123", "def456"], "days": 3 }
     * Response:      { days: 3, results: { "abc123": [...], "def456": [...] } }
     */
    app.post('/history/bulk', requireSecret, async (req, res) => {
        const { contactIds, days: rawDays } = req.body
        const days = Math.min(parseInt(rawDays || '3', 10), 3)

        if (!Array.isArray(contactIds) || contactIds.length === 0) {
            return res.status(400).json({ error: 'contactIds array is required' })
        }
        if (contactIds.length > 100) {
            return res.status(400).json({ error: 'Maximum 100 contactIds per request' })
        }

        try {
            const results = await presenceStore.getSummary(contactIds, days)
            const totalEvents = Object.values(results)
                .flatMap(days => days)
                .reduce((sum, d) => sum + d.events.length, 0)
            logger.info(
                { contactCount: contactIds.length, days, totalEvents },
                `POST /history/bulk → 200 (${contactIds.length} contacts, ${totalEvents} total events)`
            )
            res.json({ days, results })
        } catch (err) {
            logger.error({ err: err.message }, 'POST /history/bulk failed')
            res.status(500).json({ error: err.message })
        }
    })

    // ── Subscribe / unsubscribe ──────────────────────────────

    app.post('/subscribe', requireSecret, async (req, res) => {
        const { phone, contactId } = req.body
        if (!phone) return res.status(400).json({ error: 'phone is required' })

        try {
            const jid = `${phone.replace(/\D/g, '')}@s.whatsapp.net`
            await whatsappService.subscribe(jid, contactId || null)
            logger.info({ phone, contactId, jid }, 'POST /subscribe → 200')
            res.json({ ok: true, jid })
        } catch (err) {
            logger.error({ err: err.message, phone }, 'POST /subscribe failed')
            res.status(500).json({ error: err.message })
        }
    })

    app.post('/unsubscribe', requireSecret, (req, res) => {
        const { phone } = req.body
        if (!phone) return res.status(400).json({ error: 'phone is required' })

        const jid = `${phone.replace(/\D/g, '')}@s.whatsapp.net`
        whatsappService.unsubscribe(jid)
        logger.info({ phone, jid }, 'POST /unsubscribe → 200')
        res.json({ ok: true })
    })

    // Bulk subscribe — restores all tracked contacts on Flutter app startup
    app.post('/subscribe-bulk', requireSecret, async (req, res) => {
        const { contacts } = req.body   // [{ phone, contactId }, ...]
        if (!Array.isArray(contacts)) {
            return res.status(400).json({ error: 'contacts array required' })
        }

        const results = []
        for (const { phone, contactId } of contacts) {
            const jid = `${phone.replace(/\D/g, '')}@s.whatsapp.net`
            await whatsappService.subscribe(jid, contactId || null)
            results.push({ phone, jid, ok: true })
            await new Promise(r => setTimeout(r, 150))  // avoid flooding
        }

        logger.info(
            { count: results.length, jids: results.map(r => r.jid) },
            `POST /subscribe-bulk → 200 (${results.length} contacts subscribed)`
        )
        res.json({ ok: true, results })
    })

    // Logout WhatsApp session
    app.post('/logout', requireSecret, async (req, res) => {
        await whatsappService.logout()
        logger.info('POST /logout → 200 (WhatsApp session terminated)')
        res.json({ ok: true })
    })

    // ── Fallback ─────────────────────────────────────────────

    // 404
    app.use((req, res) => {
        logger.warn({ method: req.method, path: req.path }, '404 Not Found')
        res.status(404).json({ error: 'Not found' })
    })

    // Unhandled error
    app.use((err, req, res, next) => {
        logger.error({ err: err.message, stack: err.stack, path: req.path }, 'Unhandled HTTP error')
        res.status(500).json({ error: 'Internal server error' })
    })

    return app
}

module.exports = { createHttpServer }