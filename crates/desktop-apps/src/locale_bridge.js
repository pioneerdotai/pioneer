(() => {
  const origin = __LOCALE_ORIGIN__;
  if (window.top !== window || location.origin !== origin) return;
  const key = Symbol.for('pioneer.locale.bridge');
  const bridge = window[key] ??= {
    send() {
      window.postMessage(this.message, origin);
    },
  };
  bridge.message = __LOCALE_MESSAGE__;
  bridge.send();
  if (document.readyState === 'loading')
    document.addEventListener('DOMContentLoaded', () => bridge.send(), { once: true });
})();
