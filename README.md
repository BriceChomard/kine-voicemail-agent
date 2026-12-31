# Agent messages vocaux - cabinet de kinésithérapie

Workflow Mistral déployé en exécution gérée. À intervalle régulier, il lit
les notifications vocales Free Mobile dans Gmail (expéditeur vms@free-mobile.fr)
via IMAP, télécharge l'audio, le transcrit avec Voxtral, extrait les
informations du patient et l'insère dans la table patients du projet Supabase
du cabinet.

Secrets de l'espace de travail requis :
- SUPABASE_URL, SUPABASE_SERVICE_KEY : accès à la base de données.
- GMAIL_ADDRESS, GMAIL_APP_PASSWORD : accès IMAP à la boîte du cabinet.

Aucune donnée de patient n'est stockée dans ce dépôt.
