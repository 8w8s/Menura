const net = require('node:net');
const crypto = require('node:crypto');
const { spawn } = require('node:child_process');
const { MenuraClient } = require('__PKG__/menura_client.js');

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// MENURA_STOCK=1 forces the relay to advertise stock WISP only, which exercises
// the client's downgrade path: no batching, no flow credit, same bytes.
const stock = process.env.MENURA_STOCK === '1';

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
      MENURA_PASSWORD: '',
      MENURA_MOTD: 'e2e',
      ...(stock ? { MENURA_DISABLE_EXTENSIONS: '1' } : {}),
    },
    stdio: ['ignore', 'inherit', 'inherit'],
  });
  await sleep(600);

  const events = [];
  const token = Array.from({ length: 16 }, (_, i) => i + 1);
  const client = new MenuraClient(['ws://127.0.0.1:8099/', 'ws://127.0.0.1:8099/'], token);
  client.on_event((json) => events.push(JSON.parse(json)));

  let stats = JSON.parse(client.stats());
  for (let i = 0; i < 200 && !stats.channels.some((c) => c.open); i += 1) {
    await sleep(20);
    stats = JSON.parse(client.stats());
  }
  if (!stats.channels.some((c) => c.open)) throw new Error('no channel opened');

  const stream = client.open_stream('127.0.0.1', echoPort, 1);
  if (stream === 0) throw new Error('open_stream refused');
  await sleep(150);
  if (!events.some((e) => e.kind === 'continue' && e.stream === stream)) {
    throw new Error('no CONTINUE for stream ' + stream);
  }

  const total = 1024 * 1024;
  const chunk = new Uint8Array(16 * 1024);
  for (let i = 0; i < chunk.length; i += 1) chunk[i] = (i * 31) & 0xff;
  const digest = crypto.createHash('sha256');
  for (let i = 0; i < total / chunk.length; i += 1) digest.update(chunk);

  let sent = 0;
  let received = 0;
  const back = crypto.createHash('sha256');
  const deadline = Date.now() + 20000;
  const inFlightLimit = 32 * 1024;
  while (received < total && Date.now() < deadline) {
    while (sent < total && sent - received < inFlightLimit) {
      client.send(stream, chunk);
      sent += chunk.length;
    }
    const data = client.read(stream);
    if (data.length > 0) {
      back.update(data);
      received += data.length;
    } else {
      await sleep(1);
    }
  }

  const negotiated = JSON.parse(client.stats());
  const expected = digest.digest('hex');
  const actual = back.digest('hex');
  const ok = received === total && actual === expected;
  if (stock && negotiated.extensions !== '') {
    throw new Error('stock relay still negotiated ' + negotiated.extensions);
  }
  console.log(JSON.stringify({
    mode: stock ? 'stock' : 'menura',
    stream,
    sent,
    received,
    bytes_match: actual === expected,
    extensions: negotiated.extensions,
    channels: negotiated.channels,
    data_events: events.filter((e) => e.kind === 'data').length,
    server_info: events.find((e) => e.kind === 'server_info'),
  }, null, 2));

  client.close_stream(stream);
  await sleep(100);
  relay.kill();
  echo.close();
  if (!ok) throw new Error('echo mismatch');
  process.exit(0);
}

main().catch((error) => {
  console.error('E2E FAIL', error);
  process.exit(1);
});
