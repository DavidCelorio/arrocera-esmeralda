/* Service Worker – Arrocera La Esmeralda
   Permite notificaciones push aunque la app esté cerrada. */

self.addEventListener('install', event => {
  self.skipWaiting();
});

self.addEventListener('activate', event => {
  event.waitUntil(self.clients.claim());
});

self.addEventListener('push', event => {
  let data = {
    title: 'Arrocera La Esmeralda',
    body: 'Nueva alerta en planta',
    tag: 'esmeralda',
    url: '/#alertas'
  };

  try {
    if (event.data) data = Object.assign(data, event.data.json());
  } catch (e) {
    try {
      data.body = event.data ? event.data.text() : data.body;
    } catch (_) {}
  }

  const options = {
    body: data.body || 'Nueva alerta',
    tag: data.tag || 'esmeralda',
    icon: '/icon-192.png',
    badge: '/icon-192.png',
    renotify: true,
    vibrate: [200, 100, 200],
    data: { url: data.url || '/#alertas' },
    actions: [
      { action: 'open', title: 'Ver alertas' }
    ]
  };

  event.waitUntil(
    self.registration.showNotification(data.title || 'Alerta', options)
  );
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  const url = (event.notification.data && event.notification.data.url) || '/#alertas';

  event.waitUntil(
    clients.matchAll({ type: 'window', includeUncontrolled: true }).then(list => {
      for (const client of list) {
        if (client.url.includes(self.location.origin) && 'focus' in client) {
          if ('navigate' in client) client.navigate(url);
          return client.focus();
        }
      }
      if (clients.openWindow) return clients.openWindow(url);
    })
  );
});
