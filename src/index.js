// src/index.js
require('dotenv').config()

const logger        = require('./logger')
const { WsManager } = require('./ws-manager')
const { WhatsAppService } = require('./whatsapp-service')
const { createHttpServer } = require('./http-server')
const presenceStore = require('./presence-storage')

async function main() {
    logger.info('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━')
    logger.info('  WaStat Bridge v1.0.0')
    logger.info('  WhatsApp Web Presence Bridge')
    logger.info('━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━')

    // Validate required env vars
    if (!process.env.API_SECRET || process.env.API_SECRET === 'change_this_to_a_long_random_secret_token') {
        logger.error('API_SECRET not set! Copy .env.example to .env and set a secret.')
        process.exit(1)
    }

    // 1. Start WebSocket manager (Flutter clients connect here)
    const wsManager = new WsManager()
    const wsPort = parseInt(process.env.WS_PORT || '8080')
    wsManager.start(wsPort)

    // 2. Start WhatsApp service
    const waService = new WhatsAppService(wsManager)

    // Wire WsManager callbacks to WhatsApp service
    wsManager.onSubscribeRequest = (jid, contactId) => {
        waService.subscribe(jid, contactId)
    }
    wsManager.onUnsubscribeRequest = (jid) => {
        waService.unsubscribe(jid)
    }

    // 3. Start HTTP API server
    const app = createHttpServer(waService, wsManager)
    const httpPort = parseInt(process.env.HTTP_PORT || '3000')
    app.listen(httpPort, '0.0.0.0', () => {
        logger.info(`HTTP API listening on http://0.0.0.0:${httpPort}`)
    })

    // 4. Connect to WhatsApp Web (also initialises presence storage)
    await waService.connect()

    // ── Graceful shutdown ──────────────────────────────────
    const shutdown = async (signal) => {
        logger.info({ signal }, 'Shutting down...')
        wsManager.stop()
        presenceStore.stop()   // cancel the cleanup interval
        process.exit(0)
    }

    process.on('SIGINT',  () => shutdown('SIGINT'))
    process.on('SIGTERM', () => shutdown('SIGTERM'))

    process.on('uncaughtException', (err) => {
        logger.error({ err: err.message, stack: err.stack }, 'Uncaught exception')
    })
    process.on('unhandledRejection', (reason) => {
        logger.error({ reason }, 'Unhandled rejection')
    })
}

main().catch((err) => {
    logger.error({ err: err.message }, 'Fatal startup error')
    process.exit(1)
})
