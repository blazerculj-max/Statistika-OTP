// ══════════════════════════════════════════════════════════
// Service Worker — Slovenska košarka (Liga OTP banka)
// Strategija: NETWORK-FIRST (vedno sveže). Predpomnilnik je le
// zasilni padalo, če mreže res ni. Hard refresh NI več potreben.
// ══════════════════════════════════════════════════════════

const CACHE = 'skl-net-first-v1';
const SLIKE = 'skl-slike-v1';

// Ob namestitvi: takoj prevzemi krmilo (ne čakaj na zaprtje zavihkov)
self.addEventListener('install', (e) => {
  self.skipWaiting();
});

// Ob aktivaciji: počisti VSE stare predpomnilnike in prevzemi vse odprte zavihke
self.addEventListener('activate', (e) => {
  e.waitUntil(
    (async () => {
      const keys = await caches.keys();
      await Promise.all(keys.map((k) => (k === CACHE || k === SLIKE ? null : caches.delete(k))));
      await self.clients.claim();
    })()
  );
});

// Vsaka zahteva gre NAJPREJ na mrežo. Predpomnilnik samo, če mreže ni.
self.addEventListener('fetch', (e) => {
  const req = e.request;

  // Samo GET zahteve obravnavamo
  if (req.method !== 'GET') return;

  // Slike: predpomnilnik najprej. Datoteka je poimenovana po UUID-ju in se ne
  // spreminja (KZS ob zamenjavi dodeli novega). Prej je šla vsaka fotografija ob
  // vsakem ogledu znova čez mrežo, kar je na telefonu pomenilo megabajte.
  // Enako izrezi igralcev (data/izrezi/{uuid}.webp).
  const pot = new URL(req.url).pathname;
  if (pot.includes('/data/images/') || pot.includes('/data/izrezi/')) {
    e.respondWith(
      (async () => {
        const cache = await caches.open(SLIKE);
        const hit = await cache.match(req);
        if (hit) return hit;
        const fresh = await fetch(req);
        if (fresh && fresh.status === 200) cache.put(req, fresh.clone());
        return fresh;
      })()
    );
    return;
  }

  e.respondWith(
    (async () => {
      try {
        // VEDNO vprašaj strežnik. no-cache: če se datoteka ni spremenila, pride
        // odgovor 304 brez vsebine; no-store je vsakič prenesel vse znova.
        const fresh = await fetch(req, { cache: 'no-cache' });
        // Shrani kopijo v predpomnilnik (samo za zasilni offline primer)
        if (fresh && fresh.status === 200 && req.url.startsWith('http')) {
          const cache = await caches.open(CACHE);
          cache.put(req, fresh.clone());
        }
        return fresh;
      } catch (err) {
        // Mreže ni → vrni zadnjo znano kopijo, če obstaja
        const cached = await caches.match(req);
        if (cached) return cached;
        throw err;
      }
    })()
  );
});

// Dovoli strani, da ročno sproži takojšnjo posodobitev
self.addEventListener('message', (e) => {
  if (e.data === 'SKIP_WAITING') self.skipWaiting();
});

// Obvestilo pripada odprti spletki. Po dotiku odpri natanko njeno tekmo.
self.addEventListener('notificationclick',event=>{
  const hash=event.notification.data?.hash;
  if(!/^#\/liga[123]\/tekma\/\d+$/.test(hash))return;
  event.notification.close();
  event.waitUntil((async()=>{
    const target=new URL(hash,self.registration.scope);
    const windows=await self.clients.matchAll({type:'window',includeUncontrolled:true});
    const client=windows.find(c=>c.url.startsWith(self.registration.scope));
    if(!client)return self.clients.openWindow(target.href);
    await client.focus();
    client.postMessage({type:'SKL_MATCH',hash});
  })());
});
