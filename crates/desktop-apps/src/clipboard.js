// Installed before App scripts in every frame. The native WebView still owns
// permission decisions and data transfer, including HTML and PNG.
(() => {
  const clipboard = navigator.clipboard;
  if (!clipboard) return;

  // Block passive notifications, including those after an earlier paste.
  if ('onclipboardchange' in clipboard) {
    const stop = Function.prototype.call.bind(Event.prototype.stopImmediatePropagation);
    clipboard.addEventListener('clipboardchange', event => stop(event), true);
  }

  // Browser transient activation can outlive the input by several seconds.
  // Only allow a read to start during dispatch, including nested menu actions.
  // Don't retain the paste event and its DataTransfer after dispatch.
  const Ref = WeakRef;
  const deref = Function.prototype.call.bind(Ref.prototype.deref);
  const phase = Function.prototype.call.bind(
    Object.getOwnPropertyDescriptor(Event.prototype, 'eventPhase').get
  );
  const focused = document.hasFocus.bind(document);
  const visibility = Object.getOwnPropertyDescriptor(Document.prototype, 'visibilityState').get.bind(document);
  const apply = Reflect.apply;
  let input;
  let generation = 0;
  const remember = event => {
    if (event.isTrusted) input = new Ref(event);
  };
  const invalidate = () => {
    input = undefined;
    generation++;
  };
  if (window === window.top) {
    for (const type of [
      'paste', 'click', 'contextmenu', 'pointerdown', 'pointerup',
      'mousedown', 'mouseup', 'keydown', 'keyup',
    ]) {
      window.addEventListener(type, remember, true);
    }
    window.addEventListener('pagehide', invalidate, true);
    window.addEventListener('visibilitychange', invalidate, true);
  }

  const prototype = Object.getPrototypeOf(clipboard);
  for (const method of ['read', 'readText']) {
    const descriptor = Object.getOwnPropertyDescriptor(prototype, method);
    const read = descriptor?.value;
    if (typeof read !== 'function') continue;
    Object.defineProperty(prototype, method, {
      ...descriptor,
      async value(...args) {
        const event = input && deref(input);
        if (!event?.isTrusted || !phase(event) || visibility() !== 'visible' || !focused()) {
          throw new DOMException('', 'NotAllowedError');
        }
        const started = generation;
        const result = await apply(read, this, args);
        if (started !== generation || visibility() !== 'visible') {
          throw new DOMException('', 'NotAllowedError');
        }
        return result;
      },
    });
  }
})();
