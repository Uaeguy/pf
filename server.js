/**
 * PartyFinder Server
 * Central WebSocket broker for FFXI PartyFinder addon listings.
 *
 * Clients connect and exchange JSON messages.
 * The server maintains the canonical listing store and fans out
 * changes to every connected client.
 *
 * Message types (client → server):
 *   { type: "identify",    name, version }
 *   { type: "post",        listing }
 *   { type: "update",      listing }
 *   { type: "remove",      name }
 *   { type: "heartbeat"              }
 *   { type: "request_all"            }
 *
 * Message types (server → client):
 *   { type: "welcome",     listings: [...] }
 *   { type: "listing_add", listing }
 *   { type: "listing_update", listing }
 *   { type: "listing_remove", name }
 *   { type: "snapshot",    listings: [...] }
 *   { type: "error",       message }
 *   { type: "pong"                   }
 */

'use strict';

const WebSocket = require('ws');
const crypto    = require('crypto');

// ── Config ────────────────────────────────────────────────────────────────────
const PORT            = process.env.PF_PORT    || 4444;
const HOST            = process.env.PF_HOST    || '0.0.0.0';
const MAX_CLIENTS     = parseInt(process.env.PF_MAX_CLIENTS || '200');
const LISTING_TTL_MS  = 10 * 60 * 1000;   // 10 minutes without heartbeat → expire
const HEARTBEAT_MS    = 30 * 1000;         // ping clients every 30s
const MAX_DESC_LEN    = 200;
const MAX_DUTY_LEN    = 80;
const ADDON_VERSION   = '2.0.0';

// ── State ─────────────────────────────────────────────────────────────────────
// listings: Map<playerName, listingObject>
const listings = new Map();

// clients: Map<ws, { id, name, isAlive, connectedAt }>
const clients = new Map();

// ── Helpers ───────────────────────────────────────────────────────────────────
function uid() {
    return crypto.randomBytes(4).toString('hex');
}

function ts() {
    return Date.now();
}

function send(ws, obj) {
    if (ws.readyState === WebSocket.OPEN) {
        try { ws.send(JSON.stringify(obj)); } catch (_) {}
    }
}

function broadcast(obj, excludeWs = null) {
    for (const [ws] of clients) {
        if (ws !== excludeWs) send(ws, obj);
    }
}

function sanitizeListing(raw, playerName) {
    const VALID_DUTY_TYPES = new Set([
        'Mission','Quest','Assault','Dynamis','ENM',
        'CoP','ToAU','WotG','Abyssea','Other'
    ]);
    const VALID_JOBS = new Set([
        'WAR','MNK','WHM','BLM','RDM','THF','PLD','DRK',
        'BST','BRD','RNG','SAM','NIN','DRG','SMN','BLU',
        'COR','PUP','DNC','SCH','GEO','RUN'
    ]);

    if (typeof raw !== 'object' || !raw) return null;

    const name = playerName; // trust the authenticated name, not the payload

    const duty_type = VALID_DUTY_TYPES.has(raw.duty_type) ? raw.duty_type : 'Other';

    const duty = typeof raw.duty === 'string'
        ? raw.duty.replace(/[^\w\s'\-:!?]/g, '').slice(0, MAX_DUTY_LEN)
        : '';

    const description = typeof raw.description === 'string'
        ? raw.description.replace(/[^\w\s'\-:!?,\.]/g, '').slice(0, MAX_DESC_LEN)
        : '';

    const slots_total  = Math.min(Math.max(parseInt(raw.slots_total)  || 6, 1), 18);
    const slots_filled = Math.min(Math.max(parseInt(raw.slots_filled) || 1, 0), slots_total);
    const min_level    = Math.min(Math.max(parseInt(raw.min_level)    || 1, 1), 99);
    const max_level    = Math.min(Math.max(parseInt(raw.max_level)    || 99, min_level), 99);

    const jobs = Array.isArray(raw.jobs)
        ? raw.jobs.filter(j => VALID_JOBS.has(j)).slice(0, 22)
        : [];

    const zone     = typeof raw.zone     === 'string' ? raw.zone.slice(0, 50)     : 'Unknown';
    const job_info = typeof raw.job_info === 'string' ? raw.job_info.slice(0, 30) : '?';

    return {
        name, zone, job_info,
        duty_type, duty, description,
        slots_total, slots_filled,
        min_level, max_level,
        jobs,
        posted_at:  raw.posted_at  || ts(),
        updated_at: ts(),
    };
}

function expireListings() {
    const now = ts();
    for (const [name, listing] of listings) {
        if (now - listing.updated_at > LISTING_TTL_MS) {
            listings.delete(name);
            broadcast({ type: 'listing_remove', name });
            log(`Expired listing for ${name} (TTL exceeded)`);
        }
    }
}

function log(...args) {
    console.log(`[${new Date().toISOString()}]`, ...args);
}

// ── Server ────────────────────────────────────────────────────────────────────
const wss = new WebSocket.Server({ host: HOST, port: PORT }, () => {
    log(`PartyFinder server listening on ${HOST}:${PORT}`);
});

wss.on('connection', (ws, req) => {
    const ip = req.socket.remoteAddress;

    if (clients.size >= MAX_CLIENTS) {
        send(ws, { type: 'error', message: 'Server is full. Try again later.' });
        ws.close();
        return;
    }

    const clientId = uid();
    clients.set(ws, { id: clientId, name: null, isAlive: true, connectedAt: ts() });
    log(`Client connected [${clientId}] from ${ip} (${clients.size} total)`);

    // ── Message handler ──
    ws.on('message', (raw) => {
        let msg;
        try { msg = JSON.parse(raw); } catch (_) {
            send(ws, { type: 'error', message: 'Invalid JSON.' });
            return;
        }

        const client = clients.get(ws);
        if (!client) return;

        switch (msg.type) {

            // ── Identify: first message after connect ──
            case 'identify': {
                if (typeof msg.name !== 'string' || !msg.name.match(/^[A-Za-z]{3,15}$/)) {
                    send(ws, { type: 'error', message: 'Invalid player name.' });
                    return;
                }
                client.name = msg.name;

                // Send current snapshot
                send(ws, {
                    type:     'welcome',
                    listings: [...listings.values()],
                    server_version: ADDON_VERSION,
                });
                log(`Identified: ${msg.name} [${clientId}]`);
                break;
            }

            // ── Post a new listing ──
            case 'post': {
                if (!client.name) { send(ws, { type: 'error', message: 'Not identified.' }); return; }

                const listing = sanitizeListing(msg.listing, client.name);
                if (!listing) { send(ws, { type: 'error', message: 'Invalid listing data.' }); return; }

                listing.posted_at = ts();
                listings.set(client.name, listing);

                broadcast({ type: 'listing_add', listing });
                log(`New listing: ${client.name} → ${listing.duty_type} / ${listing.duty || 'N/A'}`);
                break;
            }

            // ── Update existing listing ──
            case 'update': {
                if (!client.name) { send(ws, { type: 'error', message: 'Not identified.' }); return; }
                if (!listings.has(client.name)) {
                    send(ws, { type: 'error', message: 'No active listing to update.' });
                    return;
                }

                const existing = listings.get(client.name);
                const updated  = sanitizeListing({ ...existing, ...msg.listing }, client.name);
                if (!updated) { send(ws, { type: 'error', message: 'Invalid listing data.' }); return; }

                listings.set(client.name, updated);
                broadcast({ type: 'listing_update', listing: updated });
                log(`Updated listing: ${client.name}`);
                break;
            }

            // ── Remove listing ──
            case 'remove': {
                if (!client.name) return;
                if (listings.has(client.name)) {
                    listings.delete(client.name);
                    broadcast({ type: 'listing_remove', name: client.name });
                    log(`Removed listing: ${client.name}`);
                }
                break;
            }

            // ── Heartbeat: refresh TTL on listing ──
            case 'heartbeat': {
                client.isAlive = true;
                send(ws, { type: 'pong' });
                if (client.name && listings.has(client.name)) {
                    listings.get(client.name).updated_at = ts();
                }
                break;
            }

            // ── Request full snapshot ──
            case 'request_all': {
                send(ws, { type: 'snapshot', listings: [...listings.values()] });
                break;
            }

            default:
                send(ws, { type: 'error', message: `Unknown message type: ${msg.type}` });
        }
    });

    // ── Disconnect ──
    ws.on('close', () => {
        const client = clients.get(ws);
        if (client) {
            log(`Client disconnected: ${client.name || client.id}`);
            // Don't remove listing on disconnect — it stays until TTL
            // so brief disconnects don't wipe the listing
            clients.delete(ws);
        }
    });

    ws.on('error', (err) => {
        log(`Socket error (${clients.get(ws)?.name || '?'}): ${err.message}`);
    });
});

// ── Ping / keepalive loop ─────────────────────────────────────────────────────
const pingInterval = setInterval(() => {
    for (const [ws, client] of clients) {
        if (!client.isAlive) {
            log(`Terminating unresponsive client: ${client.name || client.id}`);
            ws.terminate();
            clients.delete(ws);
            continue;
        }
        client.isAlive = false;
        if (ws.readyState === WebSocket.OPEN) ws.ping();
    }
}, HEARTBEAT_MS);

ws => { ws.on('pong', () => { const c = clients.get(ws); if (c) c.isAlive = true; }); };

// ── TTL expiry every minute ───────────────────────────────────────────────────
setInterval(expireListings, 60 * 1000);

// ── Graceful shutdown ─────────────────────────────────────────────────────────
function shutdown() {
    log('Shutting down...');
    clearInterval(pingInterval);
    wss.close(() => process.exit(0));
}
process.on('SIGINT',  shutdown);
process.on('SIGTERM', shutdown);

// ── Admin stats (logs every 5 min) ───────────────────────────────────────────
setInterval(() => {
    log(`Stats: ${clients.size} clients, ${listings.size} listings`);
}, 5 * 60 * 1000);
