// src/http-server.js
//
// REST API for Flutter app to:
//  GET  /health       → liveness probe (no auth)
//  GET  /status       → bridge health + connection state
//  GET  /qr           → get current QR code (polling fallback for late clients)
//  POST /subscribe    → track a phone number
//  POST /unsubscribe  → stop tracking
//  POST /subscribe-bulk → restore all tracked contacts on app startup
//  POST /logout       → disconnect WhatsApp session

const express = require('express')
const cors = require('cors')
const helmet = require('helmet')
const rateLimit = require('express-rate-limit')
const logger = require('./logger')

function createHttpServer(whatsappService, wsManager) {
    const app = express()

    // ── Middleware ─────────────────────────────────────────
    app.use(helmet())
    app.use(cors())
    app.use(express.json())

    // Rate limiting — 100 requests per 15 min per IP
    app.use(rateLimit({
        windowMs: 15 * 60 * 1000,
        max: 100,
        message: { error: 'Too many requests' },
    }))

    // Auth middleware
    const requireSecret = (req, res, next) => {
        const secret = req.headers['x-api-secret'] || req.body?.secret
        if (secret !== process.env.API_SECRET) {
            return res.status(401).json({ error: 'Unauthorized' })
        }
        next()
    }

    // ── Routes ─────────────────────────────────────────────

    // Health check (no auth needed)
    app.get('/health', (req, res) => {
        res.json({ ok: true, ts: Date.now() })
    })

    // Bridge + WhatsApp status
    app.get('/status', requireSecret, (req, res) => {
        const wa = whatsappService.getStatus()
        res.json({
            bridge: {
                uptime: Math.floor(process.uptime()),
                wsClients: wsManager.connectedClients,
            },
            whatsapp: wa,
        })
    })

    // FIX: QR polling fallback — clients that connect after the WebSocket QR
    // broadcast can fetch the latest cached QR here instead of waiting for the
    // next rotation. Returns 404 when no QR is available (already authenticated
    // or not yet generated).
    app.get('/qr', requireSecret, (req, res) => {
        const qr = whatsappService.currentQR
        if (!qr) {
            return res.status(404).json({
                error: 'No QR code available',
                hint: 'Either already authenticated or QR has not been generated yet',
            })
        }
        res.json({ qr })
    })

    // Subscribe to a contact's presence
    app.post('/subscribe', requireSecret, async (req, res) => {
        const { phone, contactId } = req.body

        if (!phone) {
            return res.status(400).json({ error: 'phone is required' })
        }

        try {
            const jid = `${phone.replace(/\D/g, '')}@s.whatsapp.net`
            await whatsappService.subscribe(jid, contactId || null)
            logger.info({ phone, contactId }, 'HTTP: subscribe request')
            res.json({ ok: true, jid })
        } catch (err) {
            logger.error({ err: err.message }, 'Subscribe failed')
            res.status(500).json({ error: err.message })
        }
    })

    // Unsubscribe from a contact's presence
    app.post('/unsubscribe', requireSecret, (req, res) => {
        const { phone } = req.body
        if (!phone) return res.status(400).json({ error: 'phone is required' })

        const jid = `${phone.replace(/\D/g, '')}@s.whatsapp.net`
        whatsappService.unsubscribe(jid)
        res.json({ ok: true })
    })

    // Bulk subscribe (used on app startup to restore all tracked contacts)
    app.post('/subscribe-bulk', requireSecret, async (req, res) => {
        const { contacts } = req.body  // [{ phone, contactId }, ...]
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

        logger.info({ count: results.length }, 'HTTP: bulk subscribe')
        res.json({ ok: true, results })
    })

    // Logout WhatsApp session
    app.post('/logout', requireSecret, async (req, res) => {
        await whatsappService.logout()
        res.json({ ok: true })
    })

    // 404
    app.use((req, res) => res.status(404).json({ error: 'Not found' }))

    // Error handler
    app.use((err, req, res, next) => {
        logger.error({ err: err.message }, 'HTTP server error')
        res.status(500).json({ error: 'Internal server error' })
    })

    return app
}

module.exports = { createHttpServer }