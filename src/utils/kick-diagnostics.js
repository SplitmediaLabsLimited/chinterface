import log from './logger';

/** Redact credentials and bound remote error text before exposing Kick diagnostics. */
export function safeKickText(service, value, fallback = '') {
  let text = typeof value === 'string' && value ? value : fallback;
  ['accessToken', 'refreshToken', 'access_token', 'refresh_token'].forEach(
    (key) => {
      const token = service.getConfig(key);
      if (typeof token === 'string' && token)
        text = text.split(token).join('[REDACTED]');
    }
  );
  return text
    .replace(/Bearer\s+[^\s"']+/gi, 'Bearer [REDACTED]')
    .replace(
      /(["']?(?:access[_-]?token|refresh[_-]?token|token|password|client[_-]?secret|secret|authorization|cookies?|credentials?)["']?\s*[:=]\s*)(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\r\n]*)/gi,
      '$1[REDACTED]'
    )
    .replace(/[\r\n]/g, ' ')
    .slice(0, 240);
}

/** Keep Kick diagnostics compatible with the viewer's existing logger transform. */
export function traceKick(service, event, detail = {}) {
  try {
    const safe = {};
    Object.keys(detail).forEach((key) => {
      const value = detail[key];
      if (/token|secret|password|authorization|cookie|credential/i.test(key))
        safe[key] = '[REDACTED]';
      else if (typeof value === 'string')
        safe[key] = safeKickText(service, value);
      else if (
        value == null ||
        typeof value === 'number' ||
        typeof value === 'boolean'
      )
        safe[key] = value;
      else if (key === 'error')
        safe[key] = {
          name: 'Error',
          message: safeKickText(service, value.message),
          code: value.code,
          status: value.status,
        };
      else safe[key] = '[omitted]';
    });
    const attempt = service.connectionAttempt;
    log.trace('KICK', event, {
      attemptId: attempt ? attempt.id : null,
      stage: attempt ? attempt.stage : 'idle',
      elapsedMs: attempt ? Date.now() - attempt.started : 0,
      ...safe,
    });
  } catch (error) {
    // A failing diagnostic sink must never interrupt chat.
  }
}
