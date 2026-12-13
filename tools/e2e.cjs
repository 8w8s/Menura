const net = require('node:net');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');
const { MenuraClient } = require('__PKG__/menura_client.js');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// MENURA_STOCK=1 forces the relay to advertise stock WISP only, which exercises
// the client's downgrade path: no batching, no flow credit, no resume.
const stock = process.env.MENURA_STOCK === '1';
const total = 1024 * 1024;
const reconnectAt = 384 * 1024;

async function main() {
  // echo upstream
  const echo = net.createServer((socket) => socket.pipe(socket));
  await new Promise((resolve) => echo.listen(0, '127.0.0.1', resolve));
  const echoPort = echo.address().port;

  // real relay
  const relay = spawn(process.env.MENURA_RELAY || 'target/release/menura-server', [], {
    env: {
      ...process.env,
      MENURA_LISTEN: '127.0.0.1:8099',
      MENURA_EGRESS_ALLOW: process.env.MENURA_EGRESS_ALLOW ?? '127.0.0.1/32',
      MENURA_PASSWORD: '',
      MENURA_MOTD: 'e2e',
      ...(stock ? { MENURA_DISABLE_EXTENSIONS: '1' } : {}),
    },
    stdio: ['ignore', 'inherit', 'inherit'],
  });
  await sleep(600);

  const events = [];
  // No token argument on purpose: the client has to mint its own, otherwise
  // resume silently degrades to a single connection.
  const client = new MenuraClient(['ws://127.0.0.1:8099/', 'ws://127.0.0.1:8099/']);
  // No channel is open yet, so a CONNECT cannot reach the relay. open_stream has
  // to refuse instead of leaving a stream slot nothing will ever answer.
  if (client.open_stream('127.0.0.1', echoPort, 1) !== 0) {
    throw new Error('open_stream accepted a stream with no open channel');
  }
  if (JSON.parse(client.stats()).streams !== 0) {
    throw new Error('a refused stream was still tracked');
  }
  let stream = 0;
  let received = 0;
  let callbacks = 0;
  const back = crypto.createHash('sha256');

  client.on_event((json) => {
    const event = JSON.parse(json);
    events.push(event);
    if (event.kind === 'data' && event.stream === stream) {
      // Reentrancy: calling back into the client from inside its own callback
      // used to panic with a borrowed RefCell.
      callbacks += JSON.parse(client.stats()).channels.length;
      const data = client.read(stream);
      if (data.length > 0) {
        back.update(Buffer.from(data));
        received += data.length;
      }
    }
  });

  let stats = JSON.parse(client.stats());
  for (let i = 0; i < 200 && !stats.channels.some((c) => c.open); i += 1) {
    await sleep(20);
    stats = JSON.parse(client.stats());
  }
  if (!stats.channels.some((c) => c.open)) throw new Error('no channel opened');

  stream = client.open_stream('127.0.0.1', echoPort, 1);
  if (stream === 0) throw new Error('open_stream refused');
  await sleep(150);
  if (!events.some((e) => e.kind === 'continue' && e.stream === stream)) {
    throw new Error('no CONTINUE for stream ' + stream);
  }

  const chunk = new Uint8Array(16 * 1024);
  for (let i = 0; i < chunk.length; i += 1) chunk[i] = (i * 31) & 0xff;
  const expect = crypto.createHash('sha256');
  for (let i = 0; i < total / chunk.length; i += 1) expect.update(chunk);

  let sent = 0;
  let reconnects = 0;
  let refused = 0;
  const deadline = Date.now() + 30000;
  while (received < total && Date.now() < deadline) {
    const live = JSON.parse(client.stats()).channels.some((c) => c.open);
    if (!live) {
      await sleep(2);
      continue;
    }
    if (reconnects === 0 && !stock && sent >= reconnectAt) {
      // Drop both sockets mid transfer. Everything the relay has not
      // acknowledged has to come back over the new ones.
      reconnects += 1;
      client.reconnect();
      await sleep(2);
      continue;
    }
    let wrote = false;
    while (sent < total && sent - received < 32 * 1024) {
      if (!client.send(stream, chunk)) {
        refused += 1;
        break;
      }
      sent += chunk.length;
      wrote = true;
    }
    if (!wrote) await sleep(1);
  }

  const final = JSON.parse(client.stats());
  const expected = expect.digest('hex');
  const actual = back.digest('hex');
  const closeEvents = events.filter((e) => e.kind === 'close');
  const openEvents = events.filter((e) => e.kind === 'open' && e.channel === 0);
  console.log(
    JSON.stringify(
      {
        mode: stock ? 'stock' : 'menura',
        stream,
        sent,
        received,
        bytes_match: actual === expected,
        reconnects,
        send_refused: refused,
        callback_reads: callbacks,
        open_events: openEvents.length,
        close_events: closeEvents.length,
        extensions: final.extensions,
        channels: final.channels,
        data_events: events.filter((e) => e.kind === 'data').length,
        server_info: events.find((e) => e.kind === 'server_info'),
      },
      null,
      2,
    ),
  );

  const problems = [];
  if (received !== total) problems.push('received ' + received + ' of ' + total);
  if (actual !== expected) problems.push('echo mismatch');
  if (closeEvents.length > 0) problems.push('unexpected close event');
  if (!stock && reconnects !== 1) problems.push('reconnect did not run');
  if (!stock && openEvents.length < 2) problems.push('channel never reopened');
  if (stock && final.extensions !== '') {
    problems.push('stock relay still negotiated ' + final.extensions);
  }
  if (problems.length > 0) throw new Error(problems.join(', '));

  client.close_stream(stream);
  await sleep(100);
  relay.kill();
  echo.close();
  process.exit(0);
}

main().catch((error) => {
  console.error('E2E FAIL', error);
  process.exit(1);
});
