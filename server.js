const express = require('express');
const WebSocket = require('ws');
const http = require('http');
const https = require('https');
const path = require('path');

const app = express();
app.use(express.static(path.join(__dirname, 'public')));
const server = http.createServer(app);

function derivRest(url, token, appId, method='GET') {
  return new Promise((resolve, reject) => {
    const parsed = new URL(url);
    const req = https.request({
      hostname: parsed.hostname,
      path: parsed.pathname + parsed.search,
      method,
      headers: {
        'Authorization': `Bearer ${token}`,
        'Deriv-App-ID': appId,
        'Content-Type': 'application/json',
      },
    }, (res) => {
      let data = '';
      res.on('data', d => data += d);
      res.on('end', () => {
        try {
          const body = JSON.parse(data);
          if (res.statusCode !== 200) reject(new Error(body?.errors?.[0]?.message || body?.message || `HTTP ${res.statusCode}: ${data.slice(0,200)}`));
          else resolve(body);
        } catch(e) { reject(new Error('Parse error: ' + data.slice(0, 100))); }
      });
    });
    req.on('error', reject);
    req.setTimeout(10000, () => { req.destroy(); reject(new Error('REST timeout')); });
    req.end();
  });
}

async function getPatAccounts(token, appId) {
  const body = await derivRest('https://api.derivws.com/trading/v1/options/accounts', token, appId);
  return body.data || [];
}

async function getPatWsUrl(token, appId, accountId) {
  const body = await derivRest(
    `https://api.derivws.com/trading/v1/options/accounts/${encodeURIComponent(accountId)}/otp`,
    token, appId, 'POST'
  );
  if (!body.data?.url) throw new Error('No WS URL returned: ' + JSON.stringify(body));
  return body.data.url;
}

const wss = new WebSocket.Server({ server, path: '/proxy' });

wss.on('connection', (clientWs, req) => {
  const params = new URL(req.url, 'http://localhost').searchParams;
  const appId = params.get('app_id') || '336hSpscoprWGKA3YlRwj';

  let derivWs = null;
  let patToken = null;
  let patAccountId = null;
  let authorized = false;
  let pendingMessages = [];

  function safe(obj) {
    if (clientWs.readyState === WebSocket.OPEN)
      clientWs.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
  }

  function connectToPatWs(wsUrl, onConnected) {
    if (derivWs) { try { derivWs.terminate(); } catch(e) {} }
    console.log('[WS] Connecting to PAT WS:', wsUrl.slice(0, 80));
    derivWs = new WebSocket(wsUrl);

    derivWs.on('open', () => {
      console.log('[WS] PAT WS connected!');
      authorized = true;
      if (onConnected) onConnected();
      // Flush any queued messages
      while (pendingMessages.length > 0) {
        const msg = pendingMessages.shift();
        if (derivWs.readyState === WebSocket.OPEN) derivWs.send(msg);
      }
    });

    derivWs.on('message', (data) => safe(data.toString()));

    derivWs.on('close', (code) => {
      console.log('[WS] PAT WS closed:', code);
      authorized = false;
      // Auto-reconnect on unexpected close
      if (code === 1006 && patToken && patAccountId) {
        console.log('[PAT] Auto-reconnecting...');
        setTimeout(async () => {
          try {
            const newUrl = await getPatWsUrl(patToken, appId, patAccountId);
            connectToPatWs(newUrl, null);
          } catch(e) {
            console.error('[PAT] Reconnect failed:', e.message);
            safe({ type: 'proxy_disconnected', code });
          }
        }, 2000);
      } else {
        safe({ type: 'proxy_disconnected', code });
      }
    });

    derivWs.on('error', (e) => console.error('[WS] Error:', e.message));
  }

  async function handlePatAuth(token, reqId) {
    patToken = token;
    console.log('[PAT] Starting PAT auth...');
    try {
      const accounts = await getPatAccounts(token, appId);
      console.log('[PAT] Accounts found:', accounts.length);
      if (!accounts.length) throw new Error('No Deriv accounts found for this token');

      const account =
        accounts.find(a => a.account_type === 'demo' && a.status === 'active') ||
        accounts.find(a => a.status === 'active') ||
        accounts[0];

      patAccountId = account.account_id;
      console.log('[PAT] Using account:', patAccountId);

      const wsUrl = await getPatWsUrl(token, appId, patAccountId);
      console.log('[PAT] Got WS URL ✓');

      connectToPatWs(wsUrl, () => {
        // Send authorize success to browser
        safe({
          msg_type: 'authorize',
          authorize: {
            loginid: account.account_id,
            balance: account.balance,
            currency: account.currency,
            is_virtual: account.account_type === 'demo' ? 1 : 0,
            fullname: account.name || '',
          },
          req_id: reqId,
        });
      });

    } catch(e) {
      console.error('[PAT] Auth error:', e.message);
      safe({
        msg_type: 'authorize',
        error: { message: 'Auth failed: ' + e.message, code: 'AuthorizationFailed' },
        req_id: reqId,
      });
    }
  }

  // Tell browser we're ready — wait for token
  safe({ type: 'proxy_connected' });

  clientWs.on('message', (data) => {
    const str = data.toString();
    try {
      const msg = JSON.parse(str);

      // Intercept authorize for PAT tokens
      if (msg.authorize && typeof msg.authorize === 'string') {
        if (msg.authorize.startsWith('pat_')) {
          handlePatAuth(msg.authorize, msg.req_id);
          return;
        }
      }

      // PAT WS uses underlying_symbol — transform all symbol fields
      if (msg.ticks_history && msg.symbol) {
        msg.underlying_symbol = msg.symbol;
        delete msg.symbol;
        console.log('[PAT] ticks_history → underlying_symbol:', msg.underlying_symbol);
      }
      if (msg.proposal !== undefined && msg.symbol) {
        msg.underlying_symbol = msg.symbol;
        delete msg.symbol;
        console.log('[PAT] proposal → underlying_symbol:', msg.underlying_symbol);
      }
      // Log all errors from Deriv for debugging
      const fixedStr = JSON.stringify(msg);

      // Forward to Deriv WS
      if (derivWs && derivWs.readyState === WebSocket.OPEN) {
        derivWs.send(fixedStr);
      } else {
        pendingMessages.push(fixedStr);
      }
      return;
    } catch(e) {}

    if (derivWs && derivWs.readyState === WebSocket.OPEN) {
      derivWs.send(str);
    } else {
      pendingMessages.push(str);
    }
  });

  clientWs.on('close', () => {
    authorized = false;
    patToken = null;
    if (derivWs) try { derivWs.terminate(); } catch(e) {}
  });
  clientWs.on('error', () => {
    if (derivWs) try { derivWs.terminate(); } catch(e) {}
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  console.log(`\n+--------------------------------------+\n|      SWARZ Trading Terminal          |\n|  Open: http://localhost:${PORT}          |\n+--------------------------------------+\n`);
});
