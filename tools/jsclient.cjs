// Minimal stock WISP 2.1 client in node, used to check the relay numbers
// against a second, independent implementation.
//
// Requires no packages: node 22+ ships a global WebSocket.
//
//   node tools/jsclient.cjs            # 32 MiB each way, 16 KiB frames
//   MENURA_TOTAL_MB=8 node tools/jsclient.cjs

const net = require('node:net');
const { spawn } = require('node:child_process');

const TYPE_CONNECT = 0x01;
const TYPE_DATA = 0x02;
const TYPE_INFO = 0x05;

const totalBytes =
  (Number.parseInt(process.env.MENURA_TOTAL_MB || '32', 10) || 32) * 1024 * 1024;
const frameBytes = 16 * 1024;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function header(type, stream) {
  const out = Buffer.alloc(5);
  out[0] = type;
  out.writeUInt32LE(stream, 1);
  return out;
}

function info() {
  return Buffer.concat([header(TYPE_INFO, 0), Buffer.from([2, 1])]);
}

function connect(stream, port, hostname) {
  const fixed = Buffer.alloc(3);
  fixed[0] = 1;
  fixed.writeUInt16LE(port, 1);
  return Buffer.concat([header(TYPE_CONNECT, stream), fixed, Buffer.from(hostname)]);
}

function data(stream, payload) {
  return Buffer.concat([header(TYPE_DATA, stream), payload]);
}

async function main() {
  const echo = net.createServer((socket) => socket.pipe(socket));
  await new Promise((resolve) => echo.listen(0, '127.0.0.1', resolve));
  const echoPort = echo.address().port;

  const relay = spawn(process.env.MENURA_RELAY || 'target/release/menura-server', [], {
    env: {
      ...process.env,
      MENURA_LISTEN: '127.0.0.1:8098',
      MENURA_EGRESS_ALLOW: process.env.MENURA_EGRESS_ALLOW ?? '127.0.0.1/32',
      MENURA_PASSWORD: '',
      MENURA_MOTD: 'jsclient',
    },
    stdio: ['ignore', 'inherit', 'inherit'],
  });
  await sleep(600);

  const socket = new WebSocket('ws://127.0.0.1:8098/', ['wisp']);
  socket.binaryType = 'arraybuffer';
  const receivedChunks = [];
  let received = 0;
  let resolveData = null;
  socket.addEventListener('message', (event) => {
    const frame = Buffer.from(event.data);
    const type = frame[0];
    const stream = frame.readUInt32LE(1);
    if (type === TYPE_DATA && stream === 1) {
      received += frame.length - 5;
      receivedChunks.push(frame.subarray(5));
      if (resolveData) {
        const resolve = resolveData;
        resolveData = null;
        resolve();
      }
    }
  });
  await new Promise((resolve, reject) => {
    socket.addEventListener('open', resolve);
    socket.addEventListener('error', reject);
  });
  socket.send(info());
  await sleep(150);
  socket.send(connect(1, echoPort, '127.0.0.1'));
  await sleep(150);

  // Wait until the wanted number of payload bytes have arrived, resolving on
  // every message that brought something.
  const waitFor = (wanted) =>
    new Promise((resolve) => {
      const check = () => {
        if (received >= wanted) {
          resolve();
          return;
        }
        resolveData = check;
      };
      check();
    });

  const chunk = Buffer.alloc(frameBytes, 0x42);
  const start = process.hrtime.bigint();
  let sent = 0;
  while (sent < totalBytes) {
    socket.send(data(1, chunk));
    sent += frameBytes;
    await waitFor(sent);
  }
  const wallSeconds = Number(process.hrtime.bigint() - start) / 1e9;
  const mibBothWays = (sent * 2) / (1024 * 1024) / wallSeconds;
  // Snapshot here: the latency samples below add their own echoes, and the
  // throughput number must only cover the throughput phase.
  const receivedDuring = received;

  const small = Buffer.alloc(4096, 0x24);
  const samples = [];
  for (let index = 0; index < 200; index += 1) {
    const before = received;
    const tick = process.hrtime.bigint();
    socket.send(data(1, small));
    await waitFor(before + small.length);
    samples.push(Number(process.hrtime.bigint() - tick) / 1000);
  }
  samples.sort((left, right) => left - right);
  const p50 = samples[Math.floor(samples.length / 2)];
  const p99 = samples[Math.floor((samples.length * 99) / 100)];

  let mismatch = 0;
  for (const piece of receivedChunks) {
    if (piece.length !== frameBytes && piece.length !== small.length) mismatch += 1;
  }

  console.log(
    JSON.stringify(
      {
        client: 'node',
        mode: 'stock',
        sent,
        received: receivedDuring,
        mib_per_second_both_ways: Number(mibBothWays.toFixed(1)),
        p50_us: Math.round(p50),
        p99_us: Math.round(p99),
        frames_off_size: mismatch,
      },
      null,
      2,
    ),
  );
  socket.close();
  relay.kill();
  echo.close();
  process.exit(0);
}

main().catch((error) => {
  console.error('JS CLIENT FAIL', error);
  process.exit(1);
});
