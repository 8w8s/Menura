#!/usr/bin/env node
// Stock WISP 2.1 compatibility check: INFO handshake, CONNECT, CONTINUE, DATA.
// Frames: 0x01 CONNECT, 0x02 DATA, 0x03 CONTINUE, 0x04 CLOSE, 0x05 INFO.
// Usage: node tools/wispcheck.mjs [ws://127.0.0.1:8787/wisp]
const RELAYS = [
  process.argv[2] ?? 'ws://127.0.0.1:8787/wisp',
  'wss://anura.pro/',
  'wss://wisp.mercuryworkshop.org/',
  'wss://wisp.mercurywork.shop/',
  'wss://wisp.mint.lgbt/',
];
const CLIENT_INFO = Buffer.from([0x05, 0, 0, 0, 0, 0x02, 0x01]);
const CONNECT = Buffer.concat([Buffer.from([0x01, 0x01, 0, 0, 0, 0x01, 0x50, 0x00]), Buffer.from('example.com')]);
const GET = Buffer.from('GET / HTTP/1.0\r\nHost: example.com\r\nConnection: close\r\n\r\n');
const DATA = Buffer.concat([Buffer.from([0x02, 0x01, 0, 0, 0]), GET]);
const STREAM = 1;

function attempt(url) {
  return new Promise((resolve) => {
    const t0 = Date.now();
    let open = true;
    let ws;
    let timer;
    const done = (v) => {
      if (!open) return;
      open = false;
      clearTimeout(timer);
      try { ws.close(); } catch {}
      resolve({ url, ms: Date.now() - t0, ...v });
    };
    try { ws = new WebSocket(url, ['wisp']); } catch (e) {
      return resolve({ url, ms: 0, ok: false, why: 'construct ' + e.message });
    }
    ws.binaryType = 'arraybuffer';
    timer = setTimeout(() => done({ ok: false, why: 'timeout' }), 12000);
    let stage = 0;
    let got = 0;
    ws.addEventListener('error', (e) => done({ ok: false, why: 'error ' + String(e.message ?? '') }));
    ws.addEventListener('close', (e) => done({ ok: false, why: 'closed ' + e.code }));
    ws.addEventListener('message', (e) => {
      const b = Buffer.from(e.data);
      const type = b[0];
      if (stage === 0) {
        if (type !== 0x05) return done({ ok: false, why: 'expected INFO first, got 0x' + type.toString(16) });
        stage = 1;
        ws.send(CLIENT_INFO);
        ws.send(CONNECT);
        return;
      }
      if (stage === 1) {
        // CONTINUE on stream 0 is the session credit exchange, not permission
        // to write: a relay that enforces the stock early-data rule closes any
        // stream that sends DATA before its own CONTINUE arrives.
        if (type === 0x03) {
          if (b.readUInt32LE(1) !== STREAM) return;
          stage = 2;
          ws.send(DATA);
          return;
        }
        if (type === 0x04) return done({ ok: false, why: 'connect refused, close reason 0x' + (b[5] ?? 0).toString(16) });
        if (type === 0x05) return;
        return done({ ok: false, why: 'after CONNECT got 0x' + type.toString(16) });
      }
      if (type === 0x02) {
        got += b.length - 5;
        if (got > 64) done({ ok: true, why: got + ' B' });
        return;
      }
      if (type === 0x04) return done({ ok: false, why: got ? 'closed after ' + got + ' B' : 'closed, reason 0x' + (b[5] ?? 0).toString(16) });
      if (type === 0x03) return;
      done({ ok: false, why: 'unexpected 0x' + type.toString(16) });
    });
  });
}

(async () => {
  const rows = await Promise.all(RELAYS.map(attempt));
  let good = 0;
  for (const r of rows) {
    if (r.ok) good += 1;
    console.log((r.ok ? 'ok  ' : 'FAIL') + ' ' + String(r.ms).padStart(6) + ' ms  ' + r.url + '  ' + r.why);
  }
  console.log(good + '/' + rows.length + ' relays completed the stock exchange');
  process.exit(rows[0].ok ? 0 : 1);
})();
