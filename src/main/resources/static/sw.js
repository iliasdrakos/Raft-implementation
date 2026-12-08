// Service worker of the dashboard: it lives in the browser, not in the node.
// Network first: the page always comes from the node. Only when the node does not answer
// we serve the last copy we kept, so the page still opens,
// sees that its node is down and moves to the next node that answers.
const CACHE = 'raft-dashboard';

self.addEventListener('install', e => {
  self.skipWaiting();                                                             // the new version at once
  // keep a copy already now: the first visit fetched the page before this worker existed
  e.waitUntil(caches.open(CACHE).then(c => c.add('dashboard.html')).catch(() => {}));
});
self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));

self.addEventListener('fetch', e => {
  const url = new URL(e.request.url);
  // only the page itself; /status, /events, /command ... always go to the network
  if (e.request.method !== 'GET' || url.origin !== location.origin || !url.pathname.endsWith('/dashboard.html')) return;
  e.respondWith(
    fetch(e.request)
      .then(r => {
        if (r.ok) {
          const copy = r.clone();
          caches.open(CACHE).then(c => c.put(url.pathname, copy));
        }
        return r;
      })
      .catch(() => caches.match(url.pathname).then(r => r || Response.error()))
  );
});
