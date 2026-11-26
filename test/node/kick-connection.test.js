const assert = require('assert');
const chinterface = require('../../dist/chinterface.js');
const real = {
  fetch: global.fetch,
  WebSocket: global.WebSocket,
  window: global.window,
  setTimeout: global.setTimeout,
  clearTimeout: global.clearTimeout,
  log: console.log,
  error: console.error,
};
const frames = [];
const requests = [];
const sockets = [];
const timers = new Map();
let timerId = 0;
let fetchHandler;
let services = [];
let testCount = 0;
let currentTest = '';
const flush = async () => {
  await new Promise(setImmediate);
};
const response = (data, status = 200) => ({
  ok: status >= 200 && status < 300,
  status,
  json: async () => data,
});
const descriptor = (key = 'current-key', cluster = 'eu') =>
  response({
    data: {
      connections: [
        { provider: 'pusher', credentials: { app_key: key, cluster } },
      ],
    },
  });
class Socket {
  constructor(url) {
    this.url = url;
    this.readyState = 0;
    this.sent = [];
    sockets.push(this);
  }
  open() {
    this.readyState = 1;
    this.onopen && this.onopen();
  }
  frame(event, data = {}, channel) {
    this.onmessage &&
      this.onmessage({
        data: JSON.stringify({ event, data: JSON.stringify(data), channel }),
      });
  }
  send(data) {
    if (this.throwSend) throw new Error('Send failed');
    this.sent.push(JSON.parse(data));
  }
  close() {
    this.readyState = 3;
    this.closed = true;
  }
  drop(code = 1006, reason = '') {
    this.readyState = 3;
    this.onclose && this.onclose({ code, reason });
  }
}
function service(config = {}) {
  const kick = chinterface.service('kick');
  kick.setConfig({
    chatroomId: 123,
    accessToken: 'private-access',
    refreshToken: 'private-refresh',
    ...config,
  });
  services.push(kick);
  return kick;
}
async function start(kick) {
  const promise = kick.connect();
  // Attach immediately: fixtures can fail before the test awaits the result.
  promise.catch(() => {});
  await flush();
  return { promise, socket: sockets[sockets.length - 1] };
}
function subscribe(socket) {
  socket.open();
  socket.frame('pusher:connection_established', {
    socket_id: 'fixture',
    activity_timeout: 120,
  });
  socket.frame(
    'pusher_internal:subscription_succeeded',
    {},
    'chatrooms.123.v2'
  );
}
async function fire(delay) {
  const entry = [...timers].find(([, t]) => t.delay === delay);
  assert.ok(
    entry,
    `Expected timer ${delay}, saw ${JSON.stringify(
      [...timers.values()].map((t) => t.delay)
    )}`
  );
  timers.delete(entry[0]);
  entry[1].fn();
  await flush();
}
async function test(name, callback) {
  testCount++;
  currentTest = name;
  frames.length = requests.length = sockets.length = 0;
  timers.clear();
  services = [];
  fetchHandler = async () => descriptor();
  global.window = { DEBUGLOG: true };
  global.fetch = (url, options) => {
    requests.push({ url, options });
    return fetchHandler(url, options);
  };
  global.WebSocket = Socket;
  global.setTimeout = (fn, delay) => {
    const id = ++timerId;
    timers.set(id, { fn, delay });
    return id;
  };
  global.clearTimeout = (id) => timers.delete(id);
  console.log = (...args) => frames.push(args);
  console.error = (...args) => frames.push(args);
  try {
    await callback();
  } catch (error) {
    error.message = `${name}: ${error.message}`;
    throw error;
  } finally {
    services.forEach((kick) => kick.disconnect());
    await flush();
    assert.strictEqual(timers.size, 0, `${name}: timers survived cleanup`);
  }
}
async function run() {
  await test('discovers current key and waits for the correct subscription', async () => {
    const kick = service();
    const errors = [];
    const messages = [];
    let connected = 0;
    kick.on('error', (error) => errors.push(error));
    kick.on('connected', () => connected++);
    kick.on('message', (message) => messages.push(message));
    const promise = kick.connect();
    assert.strictEqual(kick.connect(), promise);
    await flush();
    const socket = sockets[0];
    assert.ok(socket.url.startsWith('wss://ws-eu.pusher.com/app/current-key?'));
    const request = requests[0];
    assert.strictEqual(
      request.url,
      'https://web.kick.com/api/v1/realtime/connection'
    );
    assert.strictEqual(request.options.credentials, 'omit');
    assert.deepStrictEqual(
      JSON.parse(request.options.body).capabilities.accepted_providers,
      [{ provider: 'pusher' }]
    );
    assert.ok(!JSON.stringify(request).includes('private-access'));
    socket.open();
    assert.strictEqual(kick.isConnected, false);
    socket.frame('pusher:connection_established');
    assert.deepStrictEqual(socket.sent[0], {
      event: 'pusher:subscribe',
      data: { channel: 'chatrooms.123.v2' },
    });
    assert.strictEqual(kick.isConnected, false);
    socket.frame(
      'pusher_internal:subscription_succeeded',
      {},
      'chatrooms.999.v2'
    );
    assert.strictEqual(kick.isConnected, false);
    socket.frame(
      'pusher_internal:subscription_succeeded',
      {},
      'chatrooms.123.v2'
    );
    await promise;
    assert.strictEqual(connected, 1);
    socket.frame(
      'pusher_internal:subscription_succeeded',
      {},
      'chatrooms.123.v2'
    );
    assert.strictEqual(connected, 1);
    for (const id of ['first', 'second'])
      socket.frame(
        'App\\Events\\ChatMessageEvent',
        { id, content: 'PRIVATE BODY', sender: { username: 'viewer' } },
        'chatrooms.123.v2'
      );
    assert.deepStrictEqual(
      messages.map((m) => m.id),
      ['first', 'second']
    );
    socket.frame(
      'App\\Events\\ChatMessageEvent',
      { content: 'wrong room', sender: { username: 'viewer' } },
      'chatrooms.999.v2'
    );
    assert.strictEqual(messages.length, 2);
    socket.frame('pusher:ping');
    assert.strictEqual(
      socket.sent[socket.sent.length - 1].event,
      'pusher:pong'
    );
    const logs = JSON.stringify(frames);
    assert.ok(
      logs.includes('DISCOVERY DONE') &&
        logs.includes('SUBSCRIBE') &&
        logs.includes('EMIT MESSAGE')
    );
    assert.ok(logs.includes('attemptId') && logs.includes('elapsedMs'));
    for (const secret of ['private-access', 'private-refresh', 'PRIVATE BODY'])
      assert.ok(!logs.includes(secret));
    assert.strictEqual(errors.length, 0);
  });
  for (const protocol of [false, true])
    await test(`terminal 4001 ${protocol ? 'frame' : 'close'}`, async () => {
      const kick = service({ pusherKey: 'old-key' });
      const errors = [];
      let refresh = 0;
      kick.on('error', (error) => errors.push(error));
      kick.on('refresh-token', () => refresh++);
      const { promise, socket } = await start(kick);
      socket.open();
      const reason =
        'App key not in this cluster. private-access Bearer another-secret';
      if (protocol)
        socket.frame('pusher:error', { code: 4001, message: reason });
      else socket.drop(4001, reason);
      await assert.rejects(
        promise,
        (error) =>
          error.code === 4001 &&
          error.message.includes('not in this cluster') &&
          !error.message.includes('private-access') &&
          !error.message.includes('another-secret')
      );
      assert.strictEqual(errors.length, 1);
      assert.strictEqual(refresh, 0);
      assert.strictEqual(kick.reconnectTimer, null);
      assert.strictEqual(kick.getClient(), null);
      assert.ok(socket.closed);
      assert.strictEqual(timers.size, 0);
    });
  await test('explicit key/cluster skips discovery', async () => {
    const { promise, socket } = await start(
      service({ pusherKey: 'custom', pusherCluster: 'ap1' })
    );
    assert.strictEqual(requests.length, 0);
    assert.ok(socket.url.startsWith('wss://ws-ap1.pusher.com/app/custom?'));
    subscribe(socket);
    await promise;
  });
  await test('cluster override with discovery and invalid endpoint', async () => {
    const { promise, socket } = await start(service({ pusherCluster: 'us2' }));
    assert.ok(socket.url.includes('ws-us2.'));
    subscribe(socket);
    await promise;
    const bad = service({ pusherKey: 'x/../../bad' });
    await assert.rejects(bad.connect(), /Invalid Kick Pusher/);
    assert.strictEqual(bad.reconnectTimer, null);
  });
  await test('transient failures rediscover and resubscribe with backoff', async () => {
    const kick = service();
    const { promise, socket } = await start(kick);
    subscribe(socket);
    await promise;
    socket.drop(1006);
    assert.strictEqual(kick.isConnected, false);
    assert.strictEqual(kick.reconnectCurrentInterval, 1800);
    fetchHandler = async () => descriptor('rotated-key', 'us2');
    await fire(1800);
    const retry = sockets[1];
    assert.ok(retry.url.includes('/rotated-key?'));
    retry.drop(4100);
    await flush();
    assert.strictEqual(kick.reconnectCurrentInterval, 3240);
    await fire(3240);
    subscribe(sockets[2]);
    await flush();
    assert.strictEqual(kick.isConnected, true);
    assert.strictEqual(kick.reconnectAttempt, 0);
  });
  await test('manual reconnect cancels a scheduled retry', async () => {
    const kick = service();
    const first = await start(kick);
    subscribe(first.socket);
    await first.promise;
    first.socket.drop();
    const next = await start(kick);
    subscribe(next.socket);
    await next.promise;
    assert.strictEqual(timers.size, 0);
    assert.strictEqual(sockets.length, 2);
  });
  for (const phase of ['lookup', 'discovery'])
    await test(`dispose during ${phase} ignores late results`, async () => {
      let release;
      fetchHandler = () =>
        new Promise((resolve) => {
          release = resolve;
        });
      const kick = service(
        phase === 'lookup' ? { chatroomId: null, channel: 'fixture' } : {}
      );
      const { promise } = await start(kick);
      kick.disconnect();
      await assert.rejects(promise, /cancelled/);
      assert.strictEqual(timers.size, 0);
      release(
        phase === 'lookup' ? response({ chatroom: { id: 123 } }) : descriptor()
      );
      await flush();
      assert.strictEqual(sockets.length, 0);
      assert.strictEqual(kick.isConnected, false);
    });
  await test('dispose handshake and reconnect ignores stale callbacks', async () => {
    const kick = service();
    const first = await start(kick);
    const staleMessage = first.socket.onmessage;
    const staleClose = first.socket.onclose;
    kick.disconnect();
    await assert.rejects(first.promise, /cancelled/);
    const second = await start(kick);
    subscribe(second.socket);
    await second.promise;
    staleMessage({
      data: JSON.stringify({ event: 'pusher:connection_established' }),
    });
    staleClose({ code: 1006 });
    assert.strictEqual(kick.getClient(), second.socket);
    assert.strictEqual(kick.isConnected, true);
  });
  for (const phase of ['socket', 'handshake', 'subscription'])
    await test(`${phase} timeout settles and closes`, async () => {
      const kick = service({ reconnect: false });
      const { promise, socket } = await start(kick);
      if (phase !== 'socket') socket.open();
      if (phase === 'subscription')
        socket.frame('pusher:connection_established');
      await fire(15000);
      await assert.rejects(promise, new RegExp(phase + ' timed out'));
      assert.ok(socket.closed);
      assert.strictEqual(kick.isConnected, false);
    });
  await test('lookup fails with status and no socket', async () => {
    fetchHandler = async () => response({}, 403);
    const kick = service({
      chatroomId: null,
      channel: 'fixture',
      reconnect: false,
    });
    await assert.rejects(kick.connect(), (error) => error.status === 403);
    assert.strictEqual(sockets.length, 0);
    assert.ok(JSON.stringify(frames).includes('RESOLVE CHATROOM ERROR'));
    assert.strictEqual(kick.reconnectTimer, null);
  });
  await test('lookup success resolves room before discovery', async () => {
    fetchHandler = async (url) =>
      url.includes('/channels/')
        ? response({ chatroom: { id: 123 } })
        : descriptor();
    const kick = service({ chatroomId: null, channel: 'fixture' });
    const { promise, socket } = await start(kick);
    subscribe(socket);
    await promise;
    assert.strictEqual(requests.length, 2);
    assert.strictEqual(kick.getConfig('chatroomId'), 123);
  });
  for (const phase of ['fetch', 'json'])
    await test(`${phase} deadline does not hang startup`, async () => {
      fetchHandler = () =>
        phase === 'fetch'
          ? new Promise(() => {})
          : Promise.resolve({
              ok: true,
              status: 200,
              json: () => new Promise(() => {}),
            });
      const kick = service({
        chatroomId: null,
        channel: 'fixture',
        reconnect: false,
      });
      const { promise } = await start(kick);
      await fire(15000);
      await assert.rejects(promise, /request timed out/);
      assert.strictEqual(sockets.length, 0);
    });
  await test('discovery CORS/network failure uses verified public fallback', async () => {
    fetchHandler = async () => {
      throw new TypeError('Failed to fetch');
    };
    const { promise, socket } = await start(service());
    assert.ok(
      socket.url.startsWith('wss://ws-us2.pusher.com/app/34bf7a0ff419a2a775b9?')
    );
    subscribe(socket);
    await promise;
    assert.ok(JSON.stringify(frames).includes('usingFallback'));
  });
  await test('discovery unsupported provider fails explicitly', async () => {
    fetchHandler = async () =>
      response({
        data: {
          connections: [
            { provider: 'centrifugo', credentials: { url: 'ignored' } },
          ],
        },
      });
    const kick = service();
    await assert.rejects(kick.connect(), /did not offer valid/);
    assert.strictEqual(sockets.length, 0);
    assert.strictEqual(kick.reconnectTimer, null);
  });
  await test('socket and send failures settle startup', async () => {
    const kick = service({ reconnect: false });
    const { promise, socket } = await start(kick);
    socket.onerror();
    await fire(250);
    await assert.rejects(promise, /WebSocket error/);
    const next = await start(kick);
    next.socket.open();
    next.socket.throwSend = true;
    next.socket.frame('pusher:connection_established');
    await assert.rejects(next.promise, /could not be sent/);
  });
  await test('subscription rejection is terminal', async () => {
    const kick = service();
    const { promise, socket } = await start(kick);
    socket.open();
    socket.frame('pusher:connection_established');
    socket.frame('pusher:subscription_error', {
      code: 403,
      message: 'Subscription denied',
    });
    await assert.rejects(promise, /Subscription denied/);
    assert.strictEqual(kick.reconnectTimer, null);
  });
  await test('malformed messages and throwing listeners do not kill later delivery', async () => {
    const kick = service();
    const { promise, socket } = await start(kick);
    kick.on('connected', () => {
      throw new Error('consumer failure');
    });
    subscribe(socket);
    await promise;
    let received = 0;
    kick.on('message', () => received++);
    kick.clientOn('App\\Events\\ChatMessageEvent', () => {
      throw new Error('raw callback failure');
    });
    socket.onmessage({ data: '{bad json' });
    socket.frame('App\\Events\\ChatMessageEvent', { content: 'PRIVATE BODY' });
    socket.frame('App\\Events\\ChatMessageEvent', {
      content: 'PRIVATE BODY',
      sender: { username: 'viewer', identity: { badges: null } },
    });
    assert.strictEqual(received, 1);
    const logs = JSON.stringify(frames);
    assert.ok(
      logs.includes('FRAME ERROR') &&
        logs.includes('MESSAGE ERROR') &&
        logs.includes('LISTENER ERROR')
    );
    assert.ok(!logs.includes('PRIVATE BODY'));
    console.log = console.error = () => {
      throw new Error('console unavailable');
    };
    socket.frame('App\\Events\\ChatMessageEvent', {
      content: 'fine',
      sender: { username: 'viewer' },
    });
    assert.strictEqual(received, 2);
    console.log = (...args) => frames.push(args);
    console.error = (...args) => frames.push(args);
  });
  await test('remote reasons redact quoted fields and complete cookie headers', async () => {
    for (const reason of [
      '{"refresh_token":"remote-refresh","access_token":"remote-access"}',
      'Cookie: session=remote-cookie; next=second-cookie',
      'Authorization: Bearer remote-bearer',
    ]) {
      const kick = service();
      const { promise, socket } = await start(kick);
      socket.frame('pusher:error', { code: 4001, message: reason });
      await assert.rejects(promise, (error) => {
        for (const secret of [
          'remote-refresh',
          'remote-access',
          'remote-cookie',
          'second-cookie',
          'remote-bearer',
        ])
          assert.ok(!error.message.includes(secret));
        return error.code === 4001;
      });
    }
    const logs = JSON.stringify(frames);
    for (const secret of [
      'remote-refresh',
      'remote-access',
      'remote-cookie',
      'second-cookie',
      'remote-bearer',
    ])
      assert.ok(!logs.includes(secret));
  });
  await test('invalid HTTP JSON cannot leak parser body excerpts', async () => {
    fetchHandler = async () => ({
      ok: true,
      status: 200,
      json: async () => {
        if (typeof Response !== 'undefined')
          return new Response(
            'PRIVATE RESPONSE BODY {"refresh_token":"remote-refresh"}'
          ).json();
        throw new SyntaxError(
          'Unexpected token PRIVATE RESPONSE BODY {"refresh_token":"remote-refresh"}'
        );
      },
    });
    const kick = service({
      chatroomId: null,
      channel: 'fixture',
      reconnect: false,
    });
    await assert.rejects(
      kick.connect(),
      (error) =>
        error.status === 200 &&
        /JSON decoding failed/.test(error.message) &&
        !error.message.includes('PRIVATE RESPONSE BODY')
    );
    const logs = JSON.stringify(frames);
    assert.ok(
      !logs.includes('PRIVATE RESPONSE BODY') &&
        !logs.includes('remote-refresh')
    );
  });
  await test('standalone room lookup works after cancelled connect', async () => {
    let release;
    fetchHandler = () =>
      new Promise((resolve) => {
        release = resolve;
      });
    const kick = service({ chatroomId: null, channel: 'fixture' });
    const { promise } = await start(kick);
    kick.disconnect();
    await assert.rejects(promise, /cancelled/);
    release(response({ chatroom: { id: 999 } }));
    await flush();
    fetchHandler = async () => response({ chatroom: { id: 123 } });
    assert.strictEqual(await kick.resolveChatroomId(), 123);
    assert.strictEqual(kick.connectionAttempt, null);
    assert.strictEqual(sockets.length, 0);
  });
  await test('stale lookup cancellation does not log as a replacement failure', async () => {
    let release;
    let calls = 0;
    fetchHandler = async (url) => {
      if (++calls === 1)
        return new Promise((resolve) => {
          release = resolve;
        });
      return url.includes('/channels/')
        ? response({ chatroom: { id: 123 } })
        : descriptor();
    };
    const kick = service({ chatroomId: null, channel: 'old' });
    const old = await start(kick);
    kick.disconnect();
    kick.setConfig({ channel: 'new' });
    const current = await start(kick);
    await assert.rejects(old.promise, /cancelled/);
    release(response({ chatroom: { id: 999 } }));
    await flush();
    subscribe(current.socket);
    await current.promise;
    assert.ok(!JSON.stringify(frames).includes('RESOLVE CHATROOM ERROR'));
    assert.strictEqual(kick.getConfig('chatroomId'), 123);
  });
  await test('error then close preserves terminal details and settles once', async () => {
    const kick = service();
    const errors = [];
    kick.on('error', (error) => errors.push(error));
    const { promise, socket } = await start(kick);
    socket.open();
    socket.onerror();
    socket.drop(4001, 'App key not in this cluster');
    await assert.rejects(
      promise,
      (error) =>
        error.code === 4001 && error.message.includes('not in this cluster')
    );
    assert.strictEqual(errors.length, 1);
    assert.strictEqual(kick.reconnectTimer, null);
    assert.strictEqual(timers.size, 0);
  });
  await test('cancelled automatic retry stays silent after immediate replacement', async () => {
    const kick = service();
    const first = await start(kick);
    subscribe(first.socket);
    await first.promise;
    first.socket.drop();
    let release;
    fetchHandler = () =>
      new Promise((resolve) => {
        release = resolve;
      });
    await fire(1800);
    kick.disconnect();
    fetchHandler = async () => descriptor();
    const replacement = await start(kick);
    release(descriptor('stale-key'));
    await flush();
    subscribe(replacement.socket);
    await replacement.promise;
    const logs = JSON.stringify(frames);
    assert.ok(
      !logs.includes('RECONNECT ERROR') &&
        !logs.includes('Kick connection cancelled')
    );
    assert.strictEqual(kick.connectionAttempt.id, 3);
    assert.strictEqual(kick.isConnected, true);
  });
  await test('viewer startup survives a recoverable pre-subscription drop', async () => {
    const kick = service();
    let disposed = false;
    let ready = false;
    const { promise, socket } = await start(kick);
    // Model the viewer's start().catch(dispose) ownership contract.
    const startup = promise
      .then(() => {
        ready = true;
      })
      .catch((error) => {
        disposed = true;
        kick.disconnect();
        throw error;
      });
    socket.open();
    socket.frame('pusher:connection_established');
    socket.drop(1006);
    await flush();
    assert.strictEqual(disposed, false);
    assert.strictEqual(ready, false);
    assert.strictEqual(kick.connect(), promise);
    await fire(1800);
    subscribe(sockets[1]);
    await startup;
    assert.strictEqual(disposed, false);
    assert.strictEqual(ready, true);
    assert.strictEqual(kick.isConnected, true);
    assert.strictEqual(kick.reconnectAttempt, 0);
  });
  await test('dispose during startup retry wait rejects and clears retry', async () => {
    const kick = service();
    const { promise, socket } = await start(kick);
    socket.drop(1006);
    await flush();
    kick.disconnect();
    await assert.rejects(promise, /cancelled/);
    assert.strictEqual(timers.size, 0);
  });
  await test('disabling reconnect during startup backoff rejects without another lookup', async () => {
    let lookups = 0;
    fetchHandler = async () => {
      lookups++;
      return response({}, 503);
    };
    const kick = service({ chatroomId: null, channel: 'fixture' });
    const { promise } = await start(kick);
    await kick.setConfig({ reconnect: false });
    await fire(1800);
    await assert.rejects(promise, (error) => error.status === 503);
    assert.strictEqual(lookups, 1);
    assert.strictEqual(sockets.length, 0);
    assert.strictEqual(timers.size, 0);
  });
  await test('disabling reconnect after a ready drop suppresses queued recovery', async () => {
    const kick = service();
    const { promise, socket } = await start(kick);
    subscribe(socket);
    await promise;
    socket.drop();
    await kick.setConfig({ reconnect: false });
    await fire(1800);
    assert.strictEqual(sockets.length, 1);
    assert.strictEqual(kick.isConnected, false);
    assert.strictEqual(timers.size, 0);
  });
  await test('reconnect disabled does not create a timer', async () => {
    const kick = service({ reconnect: false });
    const { promise, socket } = await start(kick);
    socket.drop();
    await assert.rejects(promise);
    assert.strictEqual(timers.size, 0);
  });
}
const watchdog = real.setTimeout(() => {
  real.error(
    `kick-connection.test.js failed: ${currentTest} did not complete within 10 seconds`
  );
  process.exit(1);
}, 10000);
run()
  .then(() =>
    real.log(
      `kick-connection.test.js passed (${testCount} lifecycle/diagnostic scenarios)`
    )
  )
  .catch((error) => {
    real.error(error);
    process.exitCode = 1;
  })
  .finally(() => {
    real.clearTimeout(watchdog);
    Object.assign(global, {
      fetch: real.fetch,
      WebSocket: real.WebSocket,
      window: real.window,
      setTimeout: real.setTimeout,
      clearTimeout: real.clearTimeout,
    });
    console.log = real.log;
    console.error = real.error;
  });
