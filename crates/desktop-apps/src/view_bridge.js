(() => {
  // Windows may inject Wry scripts into subframes: only the host document owns IPC.
  if (window.top !== window) return;
  const origin = __PIONEER_ORIGIN__;
  if (origin !== null && location.origin !== origin) return;
  const token = __PIONEER_TOKEN__;
  const source = origin === null ? {} : {
    document: Array.from(crypto.getRandomValues(new Uint8Array(16)),
      byte => byte.toString(16).padStart(2, '0')).join(''),
  };
  if (origin !== null) Object.defineProperty(document, Symbol.for('pioneer.view.document'), {
    value: source.document,
  });
  let challenge;
  let epoch = -1;
  const queued = [];
  const send = (message, deadline) => {
    if (origin === null) {
      window.ipc.postMessage(JSON.stringify(message));
    } else {
      const remaining = Math.floor(deadline - performance.now());
      if (remaining <= 0) return;
      if (challenge !== undefined) {
        const expiresAt = Date.now() + remaining;
        window.ipc.postMessage(JSON.stringify({ ...message, challenge, expiresAt }));
      } else if (queued.length < 16) {
        queued.push({ message, deadline });
      }
    }
  };
  if (origin !== null) {
    const bind = value => {
      if (value.epoch <= epoch) return;
      epoch = value.epoch;
      challenge = value.challenge;
      for (const { message, deadline } of queued.splice(0)) send(message, deadline);
    };
    Object.defineProperty(document, Symbol.for('pioneer.view.bind'), { value: bind });
    const pending = Symbol.for('pioneer.view.pendingBinding');
    if (document[pending] !== undefined) {
      const value = document[pending];
      delete document[pending];
      bind(value);
    }
  }
  if (origin !== null) window.addEventListener('pagehide', () => {
    challenge = undefined;
    queued.length = 0;
  });
  window.addEventListener('message', event => {
    if (origin !== null) {
      if (event.source !== window || event.origin !== origin) return;
    } else {
      const frame = document.querySelector('iframe');
      if (!frame || event.source !== frame.contentWindow) return;
    }
    // Leave headroom before the SDK's five-second response deadline.
    const deadline = event.timeStamp + 4000;
    const data = event.data;
    if (!data || typeof data.id !== 'string' || !/^[a-zA-Z0-9-]{1,64}$/.test(data.id)) return;
    if (data.type === 'pioneer.view.setPlacement' &&
        ['fullscreen', 'bottom', 'right'].includes(data.placement)) {
      send({
        type: data.type, id: data.id, placement: data.placement, token, ...source,
      }, deadline);
    } else if (data.type === 'pioneer.view.openFloatingThread') {
      let options = null;
      try {
        const encoded = JSON.stringify(data.options);
        if (encoded && new TextEncoder().encode(encoded).length <= 12288) options = encoded;
      } catch {
        // Send a bounded invalid request for a correlated host error.
      }
      send({ type: data.type, id: data.id, options, token, ...source }, deadline);
    } else if (data.type === 'pioneer.view.close') {
      send({ type: data.type, id: data.id, token, ...source }, deadline);
    }
  });
})();
