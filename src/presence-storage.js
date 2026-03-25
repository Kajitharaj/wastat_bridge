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
const path = require('path')
const logger = require('./logger')

const RETENTION_DAYS = 3
const CLEANUP_INTERVAL = 60 * 60 * 1000   // 1 hour

let _initialised = false
let _cleanupInterval = null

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
    const y = date.getFullYear()
    const m = String(date.getMonth() + 1).padStart(2, '0')
    const d = String(date.getDate()).padStart(2, '0')
    return `${y}-${m}-${d}`
}

function _key(contactId, dateStr) {
    // Sanitise contactId so it cannot break key parsing (no colons)
    const safe = String(contactId).replace(/:/g, '_')
    return `presence:${safe}:${dateStr}`
}

function _parseKey(key) {
    // Returns { contactId, dateStr } or null
    const parts = key.split(':')
    if (parts.length < 3 || parts[0] !== 'presence') return null
    const dateStr = parts[parts.length - 1]
    const contactId = parts.slice(1, -1).join(':')  // handles contactIds with colons
    return { contactId, dateStr }
}

// ── Write ──────────────────────────────────────────────────────────────────

// Fallback dedup window used only for 'available' events where WhatsApp does
// not supply a lastSeen value. Covers the race where the WS handler and a
// history-sync call appendPresence for the same online event within seconds.
const DEDUP_WINDOW_MS = 30_000   // 30 seconds

/**
 * Determine whether `event` is a duplicate of something already in `existing`.
 *
 * Two-strategy approach:
 *
 *   unavailable  →  use lastSeen (exact match)
 *     WhatsApp sets lastSeen once when the contact goes offline and it never
 *     changes. The same event arriving via WebSocket at ts=T and again via
 *     /history/bulk at ts=T+90s will have identical lastSeen values, so ts-based
 *     windowing would miss it. Exact lastSeen match is the only reliable key.
 *
 *   available / other  →  use ts window (±DEDUP_WINDOW_MS)
 *     Online events carry no lastSeen (null). We fall back to comparing bridge
 *     recording times and accept a small window to absorb delivery jitter.
 *
 * @param {Array}  existing  - current events array for this day
 * @param {{ status: string, lastSeen: number|null, ts: number }} event
 * @returns {boolean}
 */
function _isDuplicate(existing, event) {
    if (event.status === 'unavailable' && event.lastSeen != null) {
        // Canonical identity for offline events: same status + same lastSeen
        return existing.some(
            e => e.status === 'unavailable' && e.lastSeen === event.lastSeen
        )
    }

    // Fallback for available / composing / recording — compare by ts window
    return existing.some(
        e => e.status === event.status && Math.abs(e.ts - event.ts) <= DEDUP_WINDOW_MS
    )
}

/**
 * Append a presence event to today's record for contactId.
 * Silently skips the write if the event is identified as a duplicate by
 * _isDuplicate(), preventing double-entries from concurrent WebSocket
 * broadcasts and history-sync runs even when bridge recording times differ.
 *
 * @param {string}  contactId
 * @param {{ jid: string, status: string, lastSeen: number|null, ts: number }} event
 * @returns {Promise<boolean>} true if written, false if skipped as duplicate
 */
async function appendPresence(contactId, event) {
    if (!_initialised) return false

    const key = _key(contactId, _dateStr())
    const existing = (await storage.getItem(key)) ?? []

    if (_isDuplicate(existing, event)) {
        logger.debug(
            { contactId, status: event.status, lastSeen: event.lastSeen, ts: event.ts },
            'Duplicate presence event — skipped'
        )
        return false
    }

    existing.push(event)
    await storage.setItem(key, existing)
    logger.debug(
        { contactId, status: event.status, lastSeen: event.lastSeen, ts: event.ts, dayTotal: existing.length },
        'Presence event stored'
    )
    return true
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
    const today = new Date()
    for (let i = days - 1; i >= 0; i--) {
        const d = new Date(today)
        d.setDate(d.getDate() - i)
        const dateStr = _dateStr(d)
        const key = _key(contactId, dateStr)
        const events = (await storage.getItem(key)) ?? []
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
    const cutoff = new Date()
    cutoff.setDate(cutoff.getDate() - RETENTION_DAYS)
    const cutoffStr = _dateStr(cutoff)   // YYYY-MM-DD of the oldest *allowed* day

    const keys = await storage.keys()
    let deleted = 0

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