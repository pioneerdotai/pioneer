import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('../src/clipboard.js', import.meta.url), 'utf8');
const denied = { name: 'NotAllowedError' };

// A fresh set of prototypes per document, without touching the system clipboard.
function page({ frame = false } = {}) {
  class Event {
    constructor(trusted) { this.isTrusted = trusted; }
    get eventPhase() { return this.dispatching ? 2 : 0; }
    stopImmediatePropagation() { this.stopped = true; }
  }
  class Target {
    listeners = new Map();
    addEventListener(type, listener) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(listener);
    }
    dispatch(type, run, event = new Event(true)) {
      event.dispatching = true;
      try {
        for (const listener of this.listeners.get(type) ?? []) {
          listener(event);
          if (event.stopped) return;
        }
        return run?.(event);
      } finally {
        event.dispatching = false;
      }
    }
  }
  class Document {
    focused = true;
    visible = true;
    hasFocus() { return this.focused; }
    get visibilityState() { return this.visible ? 'visible' : 'hidden'; }
  }
  class Clipboard extends Target {
    onclipboardchange = null;
    reads = 0;
    async read(options) { this.reads++; return options; }
    async readText() { this.reads++; return 'text'; }
    async write(items) { return items; }
    async writeText(text) { return text; }
  }
  const clipboard = new Clipboard();
  const window = new Target();
  window.top = frame ? {} : window;
  const document = new Document();
  vm.runInNewContext(source, { window, document, navigator: { clipboard }, Event, Document, DOMException });
  return { clipboard, window, document, Event };
}

test('paste and menu actions forward original options and leave writes untouched', async () => {
  const { clipboard, window } = page();
  const options = { unsanitized: ['text/html'] };
  const items = [{ types: ['text/plain', 'text/html', 'image/png'] }];
  assert.equal(await window.dispatch('paste', () => clipboard.read(options)), options);
  assert.equal(await window.dispatch('click', () => clipboard.readText()), 'text');
  assert.equal(await window.dispatch('keydown', () => clipboard.readText()), 'text');
  assert.equal(await clipboard.write(items), items);
  assert.equal(await clipboard.writeText('copy'), 'copy');
});

test('no startup, synthetic, replayed or delayed read reaches the native API', async () => {
  const { clipboard, window, Event } = page();
  const read = () => clipboard.readText();
  await assert.rejects(read(), denied);
  await assert.rejects(window.dispatch('paste', read, new Event(false)), denied);
  const previous = window.dispatch('click', event => event);
  previous.isTrusted = false;
  await assert.rejects(window.dispatch('click', read, previous), denied);
  await assert.rejects(window.dispatch('keydown', () => Promise.resolve().then(read)), denied);
  await assert.rejects(clipboard.read(), denied);
  assert.equal(clipboard.reads, 0);
});

test('hidden, unfocused and child documents cannot initiate reads', async () => {
  const { clipboard, window, document } = page();
  document.focused = false;
  await assert.rejects(window.dispatch('click', () => clipboard.read()), denied);
  document.focused = true;
  document.visible = false;
  await assert.rejects(window.dispatch('paste', () => clipboard.readText()), denied);
  const child = page({ frame: true });
  await assert.rejects(child.window.dispatch('click', () => child.clipboard.read()), denied);
  assert.equal(clipboard.reads + child.clipboard.reads, 0);
});

test('a document change invalidates an outstanding read even after showing again', async () => {
  for (const type of ['visibilitychange', 'pagehide']) {
    const { clipboard, window } = page();
    const pending = window.dispatch('click', () => clipboard.readText());
    window.dispatch(type);
    await assert.rejects(pending, denied);
  }
});

test('an approved paste does not enable clipboard change notifications or polling', async () => {
  const { clipboard, window } = page();
  let seen = 0;
  clipboard.addEventListener('clipboardchange', () => seen++);
  await window.dispatch('paste', () => clipboard.readText());
  clipboard.dispatch('clipboardchange');
  assert.equal(seen, 0);
  await assert.rejects(clipboard.readText(), denied);
  assert.equal(clipboard.reads, 1);
});
