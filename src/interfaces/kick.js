/**
 * Copyright (c) 2017-present, SplitmediaLabs Limited
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

import axios from 'redaxios';
import Interface from './interface';
import { traceKick, safeKickText } from '../utils/kick-diagnostics';
import {
  CHAT_MESSAGE_EVENT,
  DEFAULT_PUSHER_CLUSTER,
  DEFAULT_PUSHER_KEY,
  KICK_REALTIME_CONFIG,
  KICK_API_BASE,
  KICK_CHANNEL_LOOKUP,
  buildPusherUrl,
  extractChatFields,
  isPusherProtocolEvent,
  parsePusherFrame,
  replaceEmoteTokens,
} from '../utils/kick-pusher';
import { needsTokenRefresh, normalizeAuthError } from '../utils/token-refresh';

const MAX_MESSAGE_LENGTH = 500;

class Kick extends Interface {
  /**
   * Initialize the Interface.
   */
  constructor() {
    super();

    this.socket = null;
    this.http = null;
    this.clientListeners = {};
    this.reconnectTimer = null;
    this.connectPromise = null;
    this.intentionalDisconnect = false;
    this.connectionAttempt = null;
    this.attemptSequence = 0;
    this.diagnosticCounts = {};

    this.required = [];
    this.setConfig({
      parseEmoticon: true,
      reconnect: true,
      formatMessages: true,
      sendAs: 'user',
      connectionTimeout: 15000,
    });

    this.trace('CONSTRUCTED', {
      parseEmoticon: true,
      reconnect: true,
      formatMessages: true,
    });
  }

  /**
   * Connects the Interface to Kick's public Pusher chat socket.
   *
   * Requires `chatroomId` or `channel` (Kick slug). If `chatroomId` is omitted,
   * it is resolved from `GET https://kick.com/api/v2/channels/{slug}`.
   *
   * @return {Promise}
   */
  connect() {
    if (this.isConnected) return Promise.resolve();
    if (this.connectPromise) return this.connectPromise;
    if (!this.getConfig('chatroomId') && !this.getConfig('channel')) {
      this.trace('CONNECT FAILED', {
        reason: 'chatroomId or channel is required',
      });
      return Promise.reject(new Error('Required config options not set.'));
    }
    this.clearReconnectTimer();
    this.intentionalDisconnect = false;
    const pending = this.startAttempt().finally(() => {
      if (this.connectPromise === pending) this.connectPromise = null;
    });
    this.connectPromise = pending;
    return pending;
  }

  /** Keep viewer startup alive across recoverable failures until subscribed or disposed. */
  async startAttempt() {
    while (!this.intentionalDisconnect) {
      const attempt = {
        id: ++this.attemptSequence,
        started: Date.now(),
        stage: 'lookup',
        cancelled: false,
      };
      this.connectionAttempt = attempt;
      this.diagnosticCounts = {};
      const cancelled = new Promise((resolve, reject) => {
        attempt.cancel = reject;
      });
      let succeeded = false;
      let result;
      try {
        result = await Promise.race([this.openPusher(attempt), cancelled]);
        succeeded = true;
      } catch (error) {
        if (!this.isCurrent(attempt) || !this.connectionFailed(error, false))
          throw error;
        // A rejected startup makes the viewer dispose this service. Keep startup
        // pending through recoverable retries without accumulating promise chains.
        await new Promise((resolve, reject) => {
          attempt.cancel = reject;
          this.scheduleReconnect(resolve);
        });
        if (!this.shouldReconnect) {
          this.trace('RECONNECT SUPPRESSED', {
            code: error.code,
            reason: 'Reconnect disabled during backoff',
          });
          throw error;
        }
      }
      if (succeeded) return result;
    }
    throw new Error('Kick connection cancelled.');
  }

  /** Correlate Kick diagnostics without depending on the consumer's log sink. */
  trace(event, detail) {
    if (event === 'FRAME ERROR' || event === 'MESSAGE ERROR') {
      const occurrences = (this.diagnosticCounts[event] || 0) + 1;
      this.diagnosticCounts[event] = occurrences;
      if (occurrences !== 1 && occurrences % 100 !== 0) return;
      detail = { ...detail, occurrences };
    }
    traceKick(this, event, detail);
  }

  /** Ignore callbacks/results from disposed or superseded connections. */
  isCurrent(attempt) {
    return (
      !!attempt &&
      this.connectionAttempt === attempt &&
      !attempt.cancelled &&
      !this.intentionalDisconnect
    );
  }

  /** A consumer callback must not interrupt socket cleanup or subscription readiness. */
  emit(event, data = {}) {
    try {
      super.emit(event, data);
    } catch (error) {
      this.trace('LISTENER ERROR', {
        event,
        reason: 'Consumer callback threw',
      });
    }
  }

  /** Apply Kick-only retry policy; Pusher failures are not OAuth token expiry. */
  connectionFailed(error, schedule = true) {
    const attempt = this.connectionAttempt;
    if (!this.isCurrent(attempt)) return false;
    this.trace('CONNECT ERROR', {
      code: error.code,
      status: error.status,
      reason: error.message,
      retryable: error.retryable !== false,
    });
    this.emit('error', error);
    if (!this.isCurrent(attempt)) return false;
    if (this.shouldReconnect && error.retryable !== false) {
      if (schedule) this.scheduleReconnect();
      return true;
    }
    this.trace('RECONNECT SUPPRESSED', {
      code: error.code,
      retryable: error.retryable !== false,
    });
    return false;
  }

  /** Discover the public Pusher credentials instead of retrying a retired app key. */
  async resolvePusherConfig(attempt) {
    const override = this.getConfig('pusherKey');
    if (override)
      return {
        key: override,
        cluster: this.getConfig('pusherCluster', DEFAULT_PUSHER_CLUSTER),
      };
    attempt.stage = 'discovery';
    this.trace('DISCOVERY START');
    let json;
    try {
      json = await this.fetchJson(
        KICK_REALTIME_CONFIG,
        {
          method: 'POST',
          credentials: 'omit',
          headers: {
            'Content-Type': 'application/json',
            Accept: 'application/json',
          },
          body: JSON.stringify({
            client: {
              id: `chinterface-${Date.now()}-${
                attempt.id
              }-${Math.random().toString(16).slice(2)}`,
              type: 'web',
            },
            capabilities: { accepted_providers: [{ provider: 'pusher' }] },
          }),
        },
        attempt
      );
    } catch (error) {
      if (!this.isCurrent(attempt)) throw error;
      // Some browser origins cannot read Kick's discovery endpoint (CORS).
      this.trace('DISCOVERY ERROR', {
        reason: error.message,
        status: error.status,
        usingFallback: true,
      });
      return {
        key: DEFAULT_PUSHER_KEY,
        cluster: this.getConfig('pusherCluster', DEFAULT_PUSHER_CLUSTER),
      };
    }
    const connections = json && json.data && json.data.connections;
    const connection =
      Array.isArray(connections) &&
      connections.find((item) => item && item.provider === 'pusher');
    const credentials = connection && connection.credentials;
    if (
      !credentials ||
      typeof credentials.app_key !== 'string' ||
      typeof credentials.cluster !== 'string'
    ) {
      const error = new Error(
        'Kick did not offer valid public Pusher credentials.'
      );
      error.retryable = false;
      throw error;
    }
    this.trace('DISCOVERY DONE', {
      provider: 'pusher',
      cluster: credentials.cluster,
    });
    return {
      key: credentials.app_key,
      cluster: this.getConfig('pusherCluster', credentials.cluster),
    };
  }

  /** Bound HTTP and JSON decoding, abort on disposal, and never log response bodies. */
  async fetchJson(url, options = {}, attempt = this.connectionAttempt) {
    const controller =
      typeof AbortController !== 'undefined' ? new AbortController() : null;
    let timer;
    let active = true;
    const deadline = new Promise((resolve, reject) => {
      const abort = () => {
        if (controller) controller.abort();
        reject(new Error('Kick request cancelled.'));
      };
      if (attempt) attempt.abort = abort;
      timer = setTimeout(() => {
        if (controller) controller.abort();
        reject(new Error('Kick request timed out.'));
      }, this.getConfig('connectionTimeout', 15000));
    });
    try {
      return await Promise.race([
        deadline,
        (async () => {
          const response = await fetch(url, {
            ...options,
            ...(controller ? { signal: controller.signal } : {}),
          });
          if (!active || (attempt && !this.isCurrent(attempt)))
            throw new Error('Kick request cancelled.');
          this.trace('HTTP RESPONSE', { status: response.status });
          if (!response.ok) {
            const error = new Error(`Kick HTTP ${response.status}.`);
            error.status = response.status;
            error.retryable =
              response.status === 408 ||
              response.status === 429 ||
              response.status >= 500;
            throw error;
          }
          try {
            return await response.json();
          } catch (error) {
            // JSON parsers can include private response-body excerpts in their errors.
            const failure = new Error(
              `Kick response JSON decoding failed (HTTP ${response.status}).`
            );
            failure.status = response.status;
            throw failure;
          }
        })(),
      ]);
    } finally {
      active = false;
      clearTimeout(timer);
      if (attempt) attempt.abort = null;
    }
  }

  /** Resolve after subscription acknowledgement, rather than TCP/WebSocket open. */
  async openPusher(attempt = this.connectionAttempt) {
    const chatroomId = await this.resolveChatroomId();
    if (!this.isCurrent(attempt)) return;
    const config = await this.resolvePusherConfig(attempt);
    if (!this.isCurrent(attempt)) return;
    let url;
    try {
      url = buildPusherUrl(config.key, config.cluster);
    } catch (error) {
      error.retryable = false;
      throw error;
    }
    if (typeof WebSocket === 'undefined') {
      const error = new Error(
        'WebSocket is not available in this environment.'
      );
      error.retryable = false;
      throw error;
    }
    attempt.stage = 'socket';
    this.trace('CONNECT', {
      chatroomId,
      cluster: config.cluster,
      host: `ws-${config.cluster}.pusher.com`,
    });
    return new Promise((resolve, reject) => {
      let settled = false;
      let failed = false;
      let timer;
      let socketErrorTimer;
      let socketErrored = false;
      const socket = new WebSocket(url);
      this.socket = socket;
      const channel = `chatrooms.${chatroomId}.v2`;
      const fail = (error) => {
        if (!this.isCurrent(attempt) || failed) return;
        failed = true;
        const wasConnected = this.connected;
        this.closeSocket();
        if (!settled) {
          settled = true;
          reject(error);
        } else this.connectionFailed(error);
        if (wasConnected) this.emit('disconnected');
      };
      attempt.close = () => {
        clearTimeout(timer);
        clearTimeout(socketErrorTimer);
        socket.onopen = socket.onmessage = socket.onerror = socket.onclose = null;
        try {
          socket.close();
        } catch (error) {
          this.trace('SOCKET CLOSE ERROR', { reason: 'Socket close failed' });
        }
      };
      const armTimeout = () => {
        clearTimeout(timer);
        timer = setTimeout(
          () => fail(new Error(`Kick ${attempt.stage} timed out.`)),
          this.getConfig('connectionTimeout', 15000)
        );
      };
      armTimeout();
      socket.onopen = () => {
        if (!this.isCurrent(attempt) || failed) return;
        attempt.stage = 'handshake';
        this.trace('SOCKET OPEN', { chatroomId });
        armTimeout();
      };
      socket.onmessage = (event) => {
        if (!this.isCurrent(attempt) || failed || socketErrored) return;
        const frame = parsePusherFrame(event && event.data);
        if (frame.event === 'pusher:connection_established') {
          if (attempt.stage === 'subscription' || this.connected) return;
          attempt.stage = 'subscription';
          this.trace('HANDSHAKE DONE');
          if (
            !this.sendPusher({ event: 'pusher:subscribe', data: { channel } })
          ) {
            fail(new Error('Kick subscription request could not be sent.'));
            return;
          }
          this.trace('SUBSCRIBE', { chatroomId });
          armTimeout();
          return;
        }
        if (
          frame.event === 'pusher:error' ||
          frame.event === 'pusher:subscription_error'
        ) {
          const code = frame.data && frame.data.code;
          const error = new Error(
            safeKickText(
              this,
              frame.data && frame.data.message,
              'Kick Pusher protocol error.'
            )
          );
          error.code = typeof code === 'number' ? code : undefined;
          error.retryable =
            !(code >= 4000 && code < 4100) &&
            frame.event !== 'pusher:subscription_error';
          fail(error);
          return;
        }
        if (frame.event === 'pusher_internal:subscription_succeeded') {
          if (
            frame.channel !== channel ||
            attempt.stage !== 'subscription' ||
            settled
          )
            return;
          settled = true;
          clearTimeout(timer);
          attempt.stage = 'ready';
          this.connected = true;
          this.resetReconnect();
          this.trace('CONNECTED', { chatroomId });
          resolve();
          this.emit('connected');
          return;
        }
        if (frame.event === 'pusher:ping') {
          this.sendPusher({ event: 'pusher:pong', data: {} });
          return;
        }
        if (!frame.event) {
          this.trace('FRAME ERROR', {
            reason: 'Malformed frame or missing event',
          });
          return;
        }
        if (this.connected && (!frame.channel || frame.channel === channel))
          this.handlePusherFrame(event && event.data);
      };
      socket.onerror = () => {
        if (!this.isCurrent(attempt) || failed || socketErrored) return;
        socketErrored = true;
        this.trace('SOCKET ERROR', {
          reason: 'WebSocket error; waiting briefly for close details',
        });
        // Browsers normally deliver close immediately after error. Preserve its code/reason,
        // but settle even for implementations that never send the matching close event.
        clearTimeout(timer);
        socketErrorTimer = setTimeout(
          () =>
            fail(new Error('Kick WebSocket error; no close details received.')),
          250
        );
      };
      socket.onclose = (event) => {
        if (!this.isCurrent(attempt) || failed) return;
        const code = event && event.code;
        const reason = safeKickText(
          this,
          event && event.reason,
          'Kick socket closed.'
        );
        this.trace('DISCONNECTED', {
          chatroomId,
          wasConnected: this.connected,
          code,
          reason,
          intentional: false,
        });
        const error = new Error(
          `Kick socket closed (${code || 'unknown'}): ${reason}`
        );
        error.code = code;
        error.retryable = !(code >= 4000 && code < 4100);
        fail(error);
      };
    });
  }

  /** Detach callbacks first so a stale close cannot erase a replacement socket. */
  closeSocket() {
    const attempt = this.connectionAttempt;
    if (attempt && attempt.close) {
      attempt.close();
      attempt.close = null;
    }
    this.socket = null;
    this.connected = false;
  }

  /** Cancel all pending startup work and prevent automatic reconnection. */
  disconnect() {
    this.trace('DISCONNECT', {
      wasConnected: this.connected,
      hadSocket: this.socket !== null,
    });
    this.intentionalDisconnect = true;
    this.clearReconnectTimer();
    const attempt = this.connectionAttempt;
    this.closeSocket();
    if (attempt) {
      attempt.cancelled = true;
      if (attempt.abort) attempt.abort();
      if (attempt.cancel)
        attempt.cancel(new Error('Kick connection cancelled.'));
    }
    this.connectPromise = null;
    this.connectionAttempt = null;
  }

  /**
   * If the Interface supports writing, this method will send the given
   * message via the official Kick Public API.
   *
   * @param {string} message
   *
   * @return {Promise}
   */
  async send(message) {
    const accessToken = this.getConfig('accessToken');
    const content = typeof message === 'string' ? message : '';
    const type = this.getConfig('sendAs', 'user');
    const userId = this.getConfig('userId');

    if (!accessToken) {
      this.trace('SEND FAILED', { reason: 'accessToken not set' });
      throw new Error('accessToken not set.');
    }

    if (!content.trim()) {
      this.trace('SEND FAILED', { reason: 'empty message' });
      throw new Error('Message is empty.');
    }

    if (content.length > MAX_MESSAGE_LENGTH) {
      this.trace('SEND FAILED', {
        reason: 'message too long',
        messageLength: content.length,
      });
      throw new Error(`Message exceeds ${MAX_MESSAGE_LENGTH} characters.`);
    }

    const body = {
      content,
      type,
    };

    if (type === 'user') {
      if (!userId) {
        this.trace('SEND FAILED', { reason: 'userId not set' });
        throw new Error('userId is not set.');
      }

      body.broadcaster_user_id = Number(userId);
    }

    this.trace('SEND', {
      type,
      userId: userId || null,
      messageLength: content.length,
    });

    try {
      const result = await this.api('post', 'public/v1/chat', body);
      this.trace('SEND DONE', {
        isSent:
          result && result.data && result.data.data && result.data.data.is_sent,
      });
      return result;
    } catch (err) {
      this.trace('SEND ERROR', {
        error: {
          name: err && err.name ? err.name : 'Error',
          message: err && err.message ? err.message : String(err),
        },
      });
      throw err;
    }
  }

  /**
   * Listen to the specified Event.
   *
   * @param {string} evnt
   * @param {Function} callback
   */
  on(evnt, callback) {
    super.on(evnt, callback);

    if (evnt === 'message') {
      this.trace('LISTENER ADD', {
        event: evnt,
        channel: this.getConfig('channel'),
      });
    }
  }

  /**
   * Deletes a listener event.
   *
   * @param {string} evnt
   */
  destroy(evnt) {
    super.destroy(evnt);

    if (evnt === 'message') {
      this.trace('LISTENER REMOVE', {
        event: evnt,
        channel: this.getConfig('channel'),
      });
    }
  }

  /**
   * Handle a raw Pusher WebSocket frame (string or object).
   * Exposed for tests; also used by the live socket handler.
   *
   * @param {string|object} raw
   */
  handlePusherFrame(raw) {
    const frame = parsePusherFrame(raw);

    if (!frame.event) {
      this.trace('FRAME ERROR', { reason: 'Malformed frame or missing event' });
      return;
    }

    if (frame.event === 'pusher:ping') {
      this.sendPusher({ event: 'pusher:pong', data: {} });
      return;
    }

    if (isPusherProtocolEvent(frame.event)) {
      return;
    }

    this.trace('FRAME RECEIVED', {
      event: /^[A-Za-z0-9_\\:.-]{1,100}$/.test(frame.event)
        ? frame.event
        : 'unknown',
    });
    this.dispatchClientOn(frame.event, frame.data);

    if (frame.event === CHAT_MESSAGE_EVENT) {
      try {
        this.parseMessage(frame.data);
      } catch (error) {
        this.trace('MESSAGE ERROR', {
          reason: 'Kick chat message parsing failed',
        });
      }
    }
  }

  /**
   * Parses a Kick ChatMessageEvent into the unified message format.
   *
   * @param {object} data
   */
  parseMessage(data) {
    if (
      !data ||
      typeof data !== 'object' ||
      typeof data.content !== 'string' ||
      !data.sender ||
      (typeof data.sender.username !== 'string' &&
        typeof data.sender.slug !== 'string')
    ) {
      this.trace('MESSAGE ERROR', {
        reason: 'Invalid Kick chat message shape',
      });
      return;
    }
    const formatMessages = this.getConfig('formatMessages');
    const fields = extractChatFields(data);
    let body = this.filterXSS(fields.content);

    if (formatMessages && this.shouldParseEmoticons) {
      body = this.parseEmoticons(fields.content);
    }

    const payload = {
      id: fields.id,
      username: fields.username,
      body,
      raw: fields.content,
      timestamp: fields.timestamp,
      extra: {
        colour: fields.colour,
        badges: fields.twitchBadges,
        subscriber: fields.subscriber,
        mod: fields.mod,
        turbo: false,
        broadcaster: fields.broadcaster,
        emotes: Object.keys(fields.emotes).length ? fields.emotes : null,
        kickBadges: fields.kickBadges,
        kickBadgesV2: fields.kickBadgesV2,
        level: fields.level,
        verified: fields.verified,
        slug: fields.slug,
        identity: fields.identity,
        repliesTo: fields.repliesTo,
      },
    };

    this.trace('EMIT MESSAGE', {
      messageLength: fields.content.length,
      hasEmotes: Object.keys(fields.emotes).length > 0,
    });

    this.emit('message', payload);
  }

  /**
   * @param {string} message
   *
   * @return {string}
   */
  parseEmoticons(message) {
    return replaceEmoteTokens(this.filterXSS(message));
  }

  /**
   * Fetch and set required user data for the Interface.
   * Requires `accessToken` only (no clientId). Fills `userId`, `channel`,
   * and `username` if unset. Does not set `chatroomId`.
   *
   * @returns {Promise}
   */
  async loadUser() {
    const accessToken = this.getConfig('accessToken');

    if (!accessToken) {
      this.trace('LOAD USER FAILED', { reason: 'accessToken not set' });
      throw new Error('accessToken not set.');
    }

    this.trace('LOAD USER START', {
      accessToken: '[REDACTED]',
      channel: this.getConfig('channel') || null,
    });

    try {
      const usersResponse = await this.api('get', 'public/v1/users');
      const users =
        usersResponse && usersResponse.data && usersResponse.data.data;
      const user = Array.isArray(users) ? users[0] : users || {};
      const userId = user.user_id || user.id;
      const name = user.name || user.username;

      let slug = null;

      try {
        const channelsResponse = await this.api('get', 'public/v1/channels');
        const channels =
          channelsResponse &&
          channelsResponse.data &&
          channelsResponse.data.data;
        const channel = Array.isArray(channels) ? channels[0] : channels || {};
        slug = channel.slug || null;
      } catch (channelErr) {
        this.trace('LOAD USER CHANNELS ERROR', {
          error: {
            name: channelErr && channelErr.name ? channelErr.name : 'Error',
            message:
              channelErr && channelErr.message
                ? channelErr.message
                : String(channelErr),
          },
        });
      }

      const channel = this.getConfig('channel', slug || name);
      const username = this.getConfig('username', name || slug);
      const nextUserId = this.getConfig('userId', userId);

      this.setConfig({
        channel,
        username,
        userId: nextUserId,
      });

      this.trace('LOAD USER DONE', {
        channel,
        username,
        userId: nextUserId,
      });
    } catch (err) {
      this.trace('LOAD USER ERROR', {
        error: {
          name: err && err.name ? err.name : 'Error',
          message: err && err.message ? err.message : String(err),
        },
      });
      throw err;
    }
  }

  /**
   * Sets Config value(s) for the Interface.
   * Kick Public API is Bearer-only; `clientId` is ignored if passed.
   *
   * @param {string|object} [key]
   * @param {string|number|object} [value]
   */
  async setConfig(key, value = null) {
    super.setConfig(key, value);

    const headers = {
      Accept: 'application/json',
    };
    const accessToken = this.getConfig('accessToken');

    if (accessToken) {
      headers.Authorization = `Bearer ${accessToken}`;
    }

    this.http = axios.create({
      baseURL: KICK_API_BASE,
      headers,
      responseType: 'json',
    });

    this.trace('SET CONFIG', {
      channel: this.getConfig('channel') || null,
      username: this.getConfig('username') || null,
      userId: this.getConfig('userId') || null,
      chatroomId: this.getConfig('chatroomId') || null,
      accessToken: '[REDACTED]',
      parseEmoticon: this.getConfig('parseEmoticon'),
      reconnect: this.getConfig('reconnect'),
      formatMessages: this.getConfig('formatMessages'),
    });
  }

  /**
   * Returns the Kick Pusher WebSocket instance.
   *
   * @return {*}
   */
  getClient() {
    return this.socket;
  }

  /**
   * Check the error status and emit refresh-token or error.
   *
   * @param {*} error
   */
  checkError(error) {
    const normalized = normalizeAuthError(error);

    this.trace('CHECK ERROR', {
      code: normalized.code,
      status: normalized.status,
      reason: normalized.reason,
      message: normalized.message,
    });

    if (needsTokenRefresh('kick', error)) {
      this.trace('EMIT refresh-token');
      this.emit('refresh-token', normalized);
      return;
    }

    this.trace('EMIT error', {
      reason: normalized.reason || 'unknown',
    });
    this.emit('error', normalized);
  }

  /**
   * Name of the Interface.
   *
   * @return {string}
   */
  getName() {
    return 'Kick';
  }

  /**
   * The short & lowercase key for the Interface. Should be the same as the
   * InterfaceBag Key.
   *
   * @return {string}
   */
  getKey() {
    return 'kick';
  }

  /**
   * Returns whether the Interface supports emoticons.
   *
   * @return {boolean}
   */
  hasEmoticons() {
    return true;
  }

  /**
   * Returns whether the Interface supports writing/sending.
   *
   * @return {boolean}
   */
  hasWriting() {
    return true;
  }

  /**
   * Returns whether the Interface uses a LIVE datasource (Such as Websockets
   * or DataSource), or uses API polling.
   */
  isLive() {
    return true;
  }

  /**
   * Pass-through for Kick chatroom Pusher events (raw parsed `data` object).
   * Chat messages are also emitted as unified `message`.
   *
   * App\Events\ChatMessageEvent — viewer sent a chat message
   * App\Events\MessageDeletedEvent — a chat message was deleted
   * App\Events\ChatroomClearEvent — chat was cleared
   * App\Events\UserBannedEvent — a user was banned or timed out
   * App\Events\UserUnbannedEvent — a user ban/timeout was lifted
   * App\Events\PinnedMessageCreatedEvent — a message was pinned in chat
   * App\Events\PinnedMessageDeletedEvent — a pinned message was removed
   * App\Events\SubscriptionEvent — a user subscribed or renewed
   * App\Events\GiftedSubscriptionsEvent — a user gifted one or more subs
   * App\Events\FollowersUpdatedEvent — follower count / follow activity
   * App\Events\StreamHostEvent — another channel hosted this channel
   * App\Events\ChatroomUpdatedEvent — chatroom settings changed
   * App\Events\PollUpdateEvent — a chat poll was created or updated
   * App\Events\RewardRedeemedEvent — a channel reward was redeemed
   *
   * @param {string} evnt Kick Pusher event name
   * @param {Function} callback
   * @returns {Kick}
   */
  clientOn(evnt, callback) {
    this.trace('CLIENT ON', {
      event: evnt,
      channel: this.getConfig('channel'),
    });

    if (!this.clientListeners[evnt]) {
      this.clientListeners[evnt] = [];
    }

    this.clientListeners[evnt].push(callback);

    return this;
  }

  /**
   * Query the Kick Public API for a given method, endpoint and body/query.
   *
   * @param {string} method
   * @param {string} url
   * @param {object} data
   *
   * @return {Promise}
   */
  api(method, url, data = {}) {
    const accessToken = this.getConfig('accessToken');

    if (!accessToken) {
      this.trace('API FAILED', {
        reason: 'accessToken not set',
        method,
        url,
      });
      throw new Error('accessToken not set.');
    }

    const requestUrl =
      url +
      (method === 'get' ? '?' + new URLSearchParams(data).toString() : '');

    this.trace('API REQUEST', {
      method,
      url: requestUrl,
    });

    return this.http
      .request({
        method,
        url: requestUrl,
        data: method === 'get' ? undefined : data,
      })
      .then((response) => {
        this.trace('API RESPONSE', {
          method,
          url: requestUrl,
          status: response.status || 200,
        });
        return response;
      })
      .catch((err) => {
        this.trace('API ERROR', {
          method,
          url: requestUrl,
          status: (err && err.status) || null,
          statusText: (err && err.statusText) || null,
          message: (err && err.message) || null,
          error: {
            name: err && err.name ? err.name : 'Error',
            message: err && err.message ? err.message : String(err),
          },
        });
        this.checkError(err);
        throw err;
      });
  }

  /**
   * Resolve Pusher chatroom id from config or unofficial channel lookup.
   *
   * @return {Promise<string|number>}
   */
  async resolveChatroomId() {
    const existing = this.getConfig('chatroomId');

    if (existing) {
      return existing;
    }

    const slug = this.getConfig('channel');

    if (!slug) {
      throw new Error('chatroomId or channel is required to connect.');
    }

    const attempt = this.connectionAttempt;
    this.trace('RESOLVE CHATROOM START', { slug });

    try {
      const json = await this.fetchJson(
        `${KICK_CHANNEL_LOOKUP}/${encodeURIComponent(slug)}`,
        { credentials: 'omit' },
        attempt
      );
      if (attempt && !this.isCurrent(attempt))
        throw new Error('Kick connection cancelled.');
      const chatroomId = json && json.chatroom && json.chatroom.id;

      if (!chatroomId) {
        throw new Error('chatroom.id missing from Kick channel lookup.');
      }

      this.setConfig({ chatroomId });
      this.trace('RESOLVE CHATROOM DONE', { slug, chatroomId });
      return chatroomId;
    } catch (err) {
      if (attempt && !this.isCurrent(attempt)) throw err;
      this.trace('RESOLVE CHATROOM ERROR', {
        slug,
        error: {
          name: err && err.name ? err.name : 'Error',
          message: err && err.message ? err.message : String(err),
        },
      });
      throw err;
    }
  }

  /**
   * @param {string} evnt
   * @param {*} data
   */
  dispatchClientOn(evnt, data) {
    const listeners = this.clientListeners[evnt];

    if (!listeners || !listeners.length) {
      return;
    }

    listeners.forEach((callback) => {
      try {
        callback(data);
      } catch (error) {
        this.trace('LISTENER ERROR', { reason: 'Raw event callback threw' });
      }
    });
  }

  /**
   * @param {object} payload
   */
  sendPusher(payload) {
    if (!this.socket || this.socket.readyState !== 1) return false;
    try {
      this.socket.send(JSON.stringify(payload));
      return true;
    } catch (error) {
      this.trace('SEND ERROR', { reason: 'Pusher frame could not be sent' });
      return false;
    }
  }

  scheduleReconnect(resume) {
    this.clearReconnectTimer();
    this.increaseReconnect();
    this.reconnectCurrentInterval = Math.min(
      this.reconnectCurrentInterval,
      this.reconnectMaxInterval
    );

    this.trace('RECONNECT', {
      channel: this.getConfig('channel'),
      attempt: this.reconnectAttempt,
      delay: this.reconnectCurrentInterval,
    });

    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (resume) {
        resume();
        return;
      }
      if (!this.shouldReconnect || this.intentionalDisconnect) {
        this.trace('RECONNECT SUPPRESSED', {
          reason: 'Reconnect disabled during backoff',
        });
        return;
      }
      this.connect().catch(() => {
        // connect() reports current failures itself. Disposed/superseded retries
        // reject silently here instead of logging against a replacement attempt.
      });
    }, this.reconnectCurrentInterval);
  }

  clearReconnectTimer() {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
  }
}

export default Kick;
