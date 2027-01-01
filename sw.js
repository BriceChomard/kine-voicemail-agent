var CACHE = "kine-shell-v2";
var FICHIERS = ["./", "./index.html", "./manifest.json", "./icon.svg"];

self.addEventListener("install", function(evenement) {
  evenement.waitUntil(
    caches.open(CACHE).then(function(cache) { return cache.addAll(FICHIERS); }).then(function() { return self.skipWaiting(); })
  );
});

self.addEventListener("activate", function(evenement) {
  evenement.waitUntil(
    caches.keys().then(function(noms) {
      return Promise.all(noms.filter(function(nom) { return nom !== CACHE; }).map(function(nom) { return caches.delete(nom); }));
    }).then(function() { return self.clients.claim(); })
  );
});

self.addEventListener("fetch", function(evenement) {
  if (evenement.request.method !== "GET") return;
  var url = new URL(evenement.request.url);
  if (url.origin !== location.origin) return;
  evenement.respondWith(
    fetch(evenement.request).then(function(reponse) {
      var copie = reponse.clone();
      caches.open(CACHE).then(function(c) { c.put(evenement.request, copie); });
      return reponse;
    }).catch(function() {
      return caches.match(evenement.request).then(function(enCache) {
        return enCache || caches.match("./index.html");
      });
    })
  );
});