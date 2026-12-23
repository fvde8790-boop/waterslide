// 자이언트 워터슬라이드 레이스 - 공지 알림용 Service Worker
// (외부 푸시 서비스 없이, 페이지가 열려 있을 때 registration.showNotification 으로 공지 알림을 띄워요)
self.addEventListener('install', e => { self.skipWaiting(); });
self.addEventListener('activate', e => { e.waitUntil(self.clients.claim()); });
self.addEventListener('notificationclick', e => {
  e.notification.close();
  const data = e.notification.data || {};
  const id = data.id || '';
  e.waitUntil((async () => {
    try {
      const list = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
      if (list.length) {
        const c = list[0];
        if (c.focus) await c.focus();
        c.postMessage({ t: 'ntOpen', id });
        return;
      }
      const w = await self.clients.openWindow('/');
      if (w && id) w.postMessage({ t: 'ntOpen', id });
    } catch (err) {}
  })());
});
