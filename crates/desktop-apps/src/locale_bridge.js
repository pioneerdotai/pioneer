(() => {
  const origin = __LOCALE_ORIGIN__;
  if (window.top !== window || (origin !== null && location.origin !== origin)) return;
  const key = Symbol.for('pioneer.locale.bridge');
  const message = __LOCALE_MESSAGE__;
  const bridge = window[key] ??= {
    message,
    frames: new WeakSet(),
    send() {
      if (origin !== null) {
        window.postMessage(this.message, origin);
        return;
      }
      const frame = document.querySelector('iframe');
      if (!frame) return;
      const send = () => frame.contentWindow?.postMessage(this.message, '*');
      if (!this.frames.has(frame)) {
        this.frames.add(frame);
        frame.addEventListener('load', send);
      }
      send();
    },
  };
  bridge.message = message;
  bridge.send();
  if (document.readyState === 'loading')
    document.addEventListener('DOMContentLoaded', () => bridge.send(), { once: true });
})();
