// src/presence-storage.js
//
// Persists presence events using node-persist with a 3-day rolling window.
//
// Storage key format:  presence:{contactId}:{YYYY-MM-DD}
// Each key holds an array of PresenceEvent objects for that day.
//
// Retention policy:
//   - Keeps exactly RETENTION_DAYS (3) calendar days of data.
//   - A cleanup sweep runs at startup and then every hour.
//   - When a new calendar day begins, the oldest day's records are automatically
//     evicted on the next sweep — no manual action needed.

const storage = require('node-persist')
const path    = require('path')
const logger  = require('./logger')

const RETENTION_DAYS    = 3
const CLEANUP_INTERVAL  = 60 * 60 * 1000   // 1 hour

let _initialised      = false
let _cleanupInterval  = null

// ── Initialise ─────────────────────────────────────────────────────────────
async function init(storageDir) {
    if (_initialised) return
    await storage.init({
        dir: path.resolve(storageDir || process.env.PRESENCE_STORAGE_DIR || './presence_history'),
        forgiveParseErrors: true,
        ttl: false,           // we manage TTL manually per rolling-day logic
    })
    _initialised = true
    logger.info({ dir: storageDir || './presence_history' }, 'Presence storage initialised')

    await cleanup()

    // Schedule periodic cleanup so old days are purged automatically
    _cleanupInterval = setInterval(async () => {
        try { await cleanup() } catch (err) {
            logger.warn({ err: err.message }, 'Scheduled presence cleanup failed')
        }
    }, CLEANUP_INTERVAL)
    _cleanupInterval.unref()   // don't keep the process alive just for this
}

function stop() {
    if (_cleanupInterval) {
        clearInterval(_cleanupInterval)
        _cleanupInterval = null
    }
}

// ── Key helpers ────────────────────────────────────────────────────────────
function _dateStr(date = new Date()) {
    // YYYY-MM-DD in local time
    const y  = date.getFullYear()
    const m  = String(date.getMonth() + 1).padStart(2, '0')
    const d  = String(date.getDate()).padStart(2, '0')
    return `${y}-${m}-${d}`
}

function _key(contactId, dateStr) {
    // Sanitise contactId so it cannot break key parsing (no colons)
    const safe = String(contactId).replace(/:/g, '_')
    return ` :${safe}:${dateStr}`
}

function _parseKey(key) {
    // Returns { contactId, dateStr } or null
    const parts = key.split(':')
    if (parts.length < 3 || parts[0] !== 'presence') return null
    const dateStr   = parts[parts.length - 1]
    const contactId = parts.slice(1, -1).join(':')  // handles contactIds with colons
    return { contactId, dateStr }
}

// ── Write ──────────────────────────────────────────────────────────────────

/**
 * Append a presence event to today's record for contactId.
 *
 * @param {string}  contactId
 * @param {{ jid: string, status: string, lastSeen: number|null, ts: number }} event
 */
async function appendPresence(contactId, event) {
    if (!_initialised) return
    const key      = _key(contactId, _dateStr())
    const existing = (await storage.getItem(key)) ?? []
    existing.push(event)
    await storage.setItem(key, existing)
}

// ── Read ───────────────────────────────────────────────────────────────────

/**
 * Return the last `days` calendar days of presence events for contactId.
 * Result is sorted oldest-first, one entry per day.
 *
 * @param {string}  contactId
 * @param {number}  [days=3]
 * @returns {Promise<Array<{ date: string, events: Array }>>}
 */
async function getHistory(contactId, days = RETENTION_DAYS) {
    if (!_initialised) return []
    const result = []
    const today  = new Date()
    for (let i = days - 1; i >= 0; i--) {
        const d       = new Date(today)
        d.setDate(d.getDate() - i)
        const dateStr = _dateStr(d)
        const key     = _key(contactId, dateStr)
        const events  = (await storage.getItem(key)) ?? []
        result.push({ date: dateStr, events })
    }
    return result   // [oldest … today]
}

/**
 * Return a flat summary across all tracked contactIds for the last `days` days.
 * Useful for a dashboard-style overview endpoint.
 *
 * @param {string[]} contactIds
 * @param {number}   [days=3]
 */
async function getSummary(contactIds, days = RETENTION_DAYS) {
    const out = {}
    for (const cid of contactIds) {
        out[cid] = await getHistory(cid, days)
    }
    return out
}

// ── Cleanup ────────────────────────────────────────────────────────────────

/**
 * Delete all keys whose date is older than RETENTION_DAYS calendar days.
 * "Day 1" (the oldest retained day) is kept; anything before it is removed.
 */
async function cleanup() {
    if (!_initialised) return
    const cutoff    = new Date()
    cutoff.setDate(cutoff.getDate() - RETENTION_DAYS)
    const cutoffStr = _dateStr(cutoff)   // YYYY-MM-DD of the oldest *allowed* day

    const keys    = await storage.keys()
    let   deleted = 0

    for (const key of keys) {
        const parsed = _parseKey(key)
        if (!parsed) continue
        // String comparison works correctly for ISO date strings
        if (parsed.dateStr < cutoffStr) {
            await storage.removeItem(key)
            deleted++
            logger.debug({ key }, 'Evicted old presence record')
        }
    }

    if (deleted > 0) {
        logger.info({ deleted, cutoff: cutoffStr }, 'Presence storage cleanup complete')
    }
}

module.exports = { init, stop, appendPresence, getHistory, getSummary, cleanup }
