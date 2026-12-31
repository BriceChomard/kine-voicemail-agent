# Agent messages vocaux - cabinet de kinésithérapie

Workflow Mistral déployé en exécution gérée. Toutes les 15 minutes, il lit les
notifications vocales Free Mobile dans Gmail (expéditeur vms@free-mobile.fr),
télécharge l'audio, le transcrit avec Voxtral, extrait les informations du
patient et l'insère dans la table patients du projet Supabase du cabinet.

Secrets de l'espace de travail requis : SUPABASE_URL, SUPABASE_SERVICE_KEY.
Le connecteur gmail doit disposer d'identifiants pour l'identité du worker.

Aucune donnée de patient n'est stockée dans ce dépôt.
