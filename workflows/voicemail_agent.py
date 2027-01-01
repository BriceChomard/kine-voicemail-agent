"""Agent de traitement des messages vocaux du répondeur du cabinet."""

import asyncio
import base64
import email
import email.header
import hashlib
import imaplib
import json
import logging
import os
import re
import tempfile
import time
from typing import Optional

from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import mistralai.workflows as workflows
from pydantic import BaseModel

logger = logging.getLogger(__name__)

EXPEDITEUR = "vms@free-mobile.fr"
MOTIF_DOSSIER = "Messagerie"


class VoicemailInput(BaseModel):
    pass


def _decoder(valeur) -> str:
    if valeur is None:
        return ""
    morceaux = email.header.decode_header(valeur)
    texte = ""
    for morceau, encodage in morceaux:
        if isinstance(morceau, bytes):
            texte += morceau.decode(encodage or "utf-8", errors="replace")
        else:
            texte += morceau
    return texte


def _url_supabase() -> str:
    url = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    if url and not url.startswith("http://") and not url.startswith("https://"):
        url = "https://" + url
    if url.endswith("/rest/v1"):
        url = url[: -len("/rest/v1")]
    return url


def _trouver_dossier(mail) -> Optional[bytes]:
    statut, boites = mail.list()
    if statut != "OK":
        return None
    for ligne in boites or []:
        if not ligne:
            continue
        trouve = re.search(rb'"/" ("(?:[^"\\]|\\.)*")', ligne)
        if not trouve:
            continue
        nom_brut = trouve.group(1)
        try:
            nom_lisible = nom_brut.decode("ascii", errors="ignore")
        except Exception:
            nom_lisible = ""
        if MOTIF_DOSSIER in nom_lisible:
            return nom_brut
    return None


def _chercher_messages_bloquant() -> list:
    address = os.environ.get("GMAIL_ADDRESS", "")
    password = os.environ.get("GMAIL_APP_PASSWORD", "")
    if not address or not password:
        raise ValueError("GMAIL_ADDRESS et GMAIL_APP_PASSWORD doivent être définis.")
    mail = imaplib.IMAP4_SSL("imap.gmail.com", 993)
    mail.login(address, password)
    try:
        dossier = _trouver_dossier(mail)
        if dossier is None:
            dossier = b"INBOX"
            logger.warning("Dossier des messages vocaux introuvable, repli sur la boîte de réception.")
        statut, donnees = mail.select(dossier, readonly=True)
        statut_s, donnees_s = mail.uid("search", None, '(FROM "' + EXPEDITEUR + '")')
        uids = (donnees_s[0] or b"").split()[-20:]
        entrees = []
        for uid in uids:
            statut, msg_donnees = mail.uid("fetch", uid, "(RFC822)")
            if statut != "OK" or not msg_donnees or not msg_donnees[0]:
                continue
            brut = msg_donnees[0][1]
            message = email.message_from_bytes(brut)
            corps = ""
            for partie in message.walk():
                if partie.get_content_type() == "text/plain" and not corps:
                    charge = partie.get_payload(decode=True)
                    corps = charge.decode("utf-8", errors="replace") if charge else ""
            appelant = re.search(r"De\s*:\s*([0-9+ ]+)", corps)
            le = re.search(r"Le\s*:\s*([\d\-: ]+)", corps)
            duree = re.search(r"Duree?\s*:\s*(\d+)", corps, re.IGNORECASE)
            entrees.append({
                "uid": uid.decode("ascii"),
                "messageId": message.get("Message-ID") or uid.decode("ascii"),
                "corps": corps.strip(),
                "numero_appelant": appelant.group(1).strip() if appelant else None,
                "date_message": le.group(1).strip() if le else None,
                "duree_secondes": int(duree.group(1)) if duree else None,
            })
        return entrees
    finally:
        try:
            mail.logout()
        except Exception:
            pass


@workflows.activity(name="chercher-messages-vocaux")
async def chercher_messages_vocaux() -> list:
    entrees = await asyncio.to_thread(_chercher_messages_bloquant)
    logger.info("Messages vocaux trouvés dans la boîte : %d", len(entrees))
    return entrees


def _charger_audio_bloquant(uid: str) -> dict:
    address = os.environ.get("GMAIL_ADDRESS", "").strip()
    password = os.environ.get("GMAIL_APP_PASSWORD", "").strip()
    if not uid or not address or not password:
        return {}
    mail = imaplib.IMAP4_SSL("imap.gmail.com", 993)
    mail.login(address, password)
    try:
        dossier = _trouver_dossier(mail)
        if dossier is None:
            dossier = b"INBOX"
        mail.select(dossier, readonly=True)
        statut, msg_donnees = mail.uid("fetch", uid.encode("ascii"), "(RFC822)")
        if statut != "OK" or not msg_donnees or not msg_donnees[0]:
            return {}
        message = email.message_from_bytes(msg_donnees[0][1])
        for partie in message.walk():
            nom = _decoder(partie.get_filename())
            if nom and nom.lower().endswith(".wav"):
                charge = partie.get_payload(decode=True)
                if charge:
                    return {"attachmentName": nom, "audio_base64": base64.b64encode(charge).decode("ascii")}
        return {}
    finally:
        try:
            mail.logout()
        except Exception:
            pass


@workflows.activity(name="charger-audio")
async def charger_audio(uid: str) -> dict:
    return await asyncio.to_thread(_charger_audio_bloquant, uid)


@workflows.activity(name="filtrer-nouveaux")
async def filtrer_nouveaux(entrees: list) -> list:
    import httpx

    if not entrees:
        return []
    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        return entrees
    headers = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
    }
    nouveaux = []
    async with httpx.AsyncClient(timeout=30) as http:
        for entree in entrees:
            deja_la = False
            try:
                r = await http.post(
                    supabase_url + "/rest/v1/rpc/message_deja_traite",
                    headers=headers,
                    json={"p_message_id": entree.get("messageId") or ""},
                )
                if r.status_code != 200:
                    logger.warning("RPC message_deja_traite code=%s corps=%s", r.status_code, r.text[:300])
                deja_la = r.status_code == 200 and r.json() is True
            except Exception as error:
                logger.warning("Vérification de doublon impossible : %s", error)
            if not deja_la:
                nouveaux.append(entree)
    logger.info("Messages vocaux réellement nouveaux : %d", len(nouveaux))
    return nouveaux


def _marquer_lu_bloquant(uid: str) -> None:
    address = os.environ.get("GMAIL_ADDRESS", "")
    password = os.environ.get("GMAIL_APP_PASSWORD", "")
    mail = imaplib.IMAP4_SSL("imap.gmail.com", 993)
    mail.login(address, password)
    try:
        dossier = _trouver_dossier(mail) or b"INBOX"
        mail.select(dossier)
        mail.uid("store", uid, "+FLAGS", "(\\Seen)")
    finally:
        try:
            mail.logout()
        except Exception:
            pass


@workflows.activity(name="marquer-lu")
async def marquer_lu(uid: str) -> None:
    await asyncio.to_thread(_marquer_lu_bloquant, uid)


@workflows.activity(name="transcrire-audio")
async def transcrire_audio(audio_base64: str, nom_fichier: str) -> str:
    from mistralai.client import Mistral

    chemin = os.path.join(tempfile.gettempdir(), (nom_fichier or "message.wav").replace("/", "_"))
    with open(chemin, "wb") as fichier:
        fichier.write(base64.b64decode(audio_base64))
    try:
        api_key = os.environ.get("MISTRAL_API_KEY")
        client = Mistral(api_key=api_key) if api_key else Mistral()
        with open(chemin, "rb") as audio:
            transcription = client.audio.transcriptions.complete(
                model="voxtral-mini-transcribe-3",
                file={"file_name": os.path.basename(chemin), "content": audio},
            )
        texte = transcription.text if hasattr(transcription, "text") else str(transcription)
        logger.info("Transcription : %s", texte[:200])
        return texte
    finally:
        if os.path.exists(chemin):
            os.remove(chemin)


LIEN_CONFIRMATION = "https://bricechomard.github.io/kine-voicemail-agent/confirmation.html"
MESSAGE_ACCUSE = ("Bonjour, l'Espace Sante MEDIKERJEAN a recu votre demande. Nous vous rappellerons "
                  "des qu'un creneau se libere. Un lien de confirmation suivra chaque lundi.")
MESSAGE_RAPPEL = "MEDIKERJEAN: Rester sur la liste d'attente : {lien}"


def _maintenant():
    try:
        return datetime.now(ZoneInfo("Europe/Paris"))
    except Exception:
        return datetime.now(timezone.utc)


def _ovh_appeler(methode: str, chemin: str, corps=None):
    import httpx

    base = "https://eu.api.ovh.com/1.0"
    url = base + chemin
    corps_texte = json.dumps(corps, separators=(",", ":")) if corps is not None else ""
    horodatage = int(time.time())
    signature = "$1$" + hashlib.sha1(
        "+".join([
            os.environ.get("OVH_APPLICATION_SECRET", ""),
            os.environ.get("OVH_CONSUMER_KEY", ""),
            methode,
            url,
            corps_texte,
            str(horodatage),
        ]).encode("utf-8")
    ).hexdigest()
    entetes = {
        "X-Ovh-Application": os.environ.get("OVH_APPLICATION_KEY", ""),
        "X-Ovh-Consumer": os.environ.get("OVH_CONSUMER_KEY", ""),
        "X-Ovh-Timestamp": str(horodatage),
        "X-Ovh-Signature": signature,
        "Content-Type": "application/json",
    }
    with httpx.Client(timeout=30) as http:
        if methode == "GET":
            reponse = http.get(url, headers=entetes)
        else:
            reponse = http.post(url, headers=entetes, content=corps_texte)
        if reponse.status_code >= 400:
            logger.error("OVH a refuse l'appel %s : code=%s corps=%s", chemin, reponse.status_code, reponse.text[:300])
        reponse.raise_for_status()
        try:
            return reponse.json()
        except Exception:
            return {}


def _normaliser_numero(numero) -> Optional[str]:
    numero = "".join(caractere for caractere in (numero or "") if caractere.isdigit() or caractere == "+")
    if not numero:
        return None
    if numero.startswith("+33"):
        return numero
    if numero.startswith("0"):
        return "+33" + numero[1:]
    if numero.startswith("33"):
        return "+" + numero
    if not numero.startswith("+"):
        return None
    return numero


@workflows.activity(name="envoyer-sms")
async def envoyer_sms(numero: str, message: str) -> bool:
    service = os.environ.get("OVH_SMS_SERVICE", "").strip()
    destinataire = _normaliser_numero(numero)
    if not service or not destinataire:
        logger.warning("Envoi de SMS impossible : service ou numero manquant.")
        return False
    corps = {
        "message": message,
        "receivers": [destinataire],
        "senderForResponse": True,
        "noStopClause": True,
    }
    resultat = await asyncio.to_thread(_ovh_appeler, "POST", "/sms/" + service + "/jobs", corps)
    logger.info("SMS envoye a %s : %s", destinataire, json.dumps(resultat)[:200])
    return isinstance(resultat, dict) and bool(resultat)


@workflows.activity(name="maj-champs-patient")
async def marquer_champs_patient(identifiant: str, champs: dict) -> None:
    import httpx

    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key or not identifiant:
        return
    entetes = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=30) as http:
        reponse = await http.patch(
            supabase_url + "/rest/v1/patients?id=eq." + str(identifiant),
            headers=entetes,
            json=champs,
        )
        reponse.raise_for_status()


@workflows.activity(name="maj-credits-sms")
async def maj_credits_sms() -> None:
    import httpx

    service = os.environ.get("OVH_SMS_SERVICE", "").strip()
    if not service:
        return
    infos = await asyncio.to_thread(_ovh_appeler, "GET", "/sms/" + service)
    restants = infos.get("creditsLeft")
    if restants is None:
        return
    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        return
    entetes = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=30) as http:
        reponse_patch = await http.patch(
            supabase_url + "/rest/v1/app_config?id=eq.1",
            headers=entetes,
            json={"credits_sms": int(restants)},
        )
        if reponse_patch.status_code >= 400:
            logger.error("Ecriture du solde SMS refusee (code %s) : verifier que la colonne credits_sms existe.", reponse_patch.status_code)
            return
    logger.info("Credits SMS restants mis a jour : %s", restants)


BUCKET_AUDIO = "messages-vocaux"



ICONE_IOS_B64 = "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"


@workflows.activity(name="assurer-icone")
async def assurer_icone() -> str:
    import base64
    import httpx

    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        return ""
    url_publique = supabase_url + "/storage/v1/object/public/" + BUCKET_AUDIO + "/icon-ios.png"

    def _envoyer():
        entetes = {
            "apikey": supabase_key,
            "Authorization": "Bearer " + supabase_key,
            "Content-Type": "image/png",
        }
        with httpx.Client(timeout=30) as http:
            existante = http.head(url_publique)
            if existante.status_code < 400:
                return url_publique
            http.post(
                supabase_url + "/storage/v1/bucket",
                headers={"apikey": supabase_key, "Authorization": "Bearer " + supabase_key, "Content-Type": "application/json"},
                json={"name": BUCKET_AUDIO, "public": True},
            )
            donnees = base64.b64decode(ICONE_IOS_B64)
            reponse = http.post(
                supabase_url + "/storage/v1/object/" + BUCKET_AUDIO + "/icon-ios.png",
                headers=entetes,
                content=donnees,
            )
            if reponse.status_code >= 400:
                logger.error("Icone iOS non stockee : %s", reponse.text[:200])
                return ""
            logger.info("Icone iOS deposee dans le stockage.")
            return url_publique

    return await asyncio.to_thread(_envoyer)



@workflows.activity(name="stocker-audio")
async def stocker_audio(message_id: str, audio_base64: str) -> str:
    import base64
    import httpx

    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key or not audio_base64 or not message_id:
        return ""

    def _envoyer():
        entetes = {
            "apikey": supabase_key,
            "Authorization": "Bearer " + supabase_key,
            "Content-Type": "application/octet-stream",
        }
        entetes_json = {
            "apikey": supabase_key,
            "Authorization": "Bearer " + supabase_key,
            "Content-Type": "application/json",
        }
        nom_objet = re.sub(r"[^A-Za-z0-9_.-]", "_", message_id) + ".wav"
        donnees = base64.b64decode(audio_base64)
        with httpx.Client(timeout=60) as http:
            http.post(
                supabase_url + "/storage/v1/bucket",
                headers=entetes_json,
                json={"name": BUCKET_AUDIO, "public": True},
            )
            reponse = http.post(
                supabase_url + "/storage/v1/object/" + BUCKET_AUDIO + "/" + nom_objet,
                headers=entetes,
                content=donnees,
            )
            reponse.raise_for_status()
        return supabase_url + "/storage/v1/object/public/" + BUCKET_AUDIO + "/" + nom_objet

    return await asyncio.to_thread(_envoyer)


@workflows.activity(name="jour-semaine")
async def jour_semaine() -> int:
    return _maintenant().weekday()


@workflows.activity(name="rappel-hebdomadaire")
async def rappel_hebdomadaire() -> int:
    import httpx

    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        return 0
    entetes = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=30) as http:
        reponse = await http.post(
            supabase_url + "/rest/v1/rpc/patients_a_relancer",
            headers=entetes,
            json={},
        )
        reponse.raise_for_status()
        a_relancer = reponse.json() or []
    logger.info(
        "Rappels differees a la file d'envoi manuelle de l'application : %d patient(s).",
        len([p for p in a_relancer if p.get("telephone") and p.get("token")]),
    )
    return len(a_relancer)


EXTRACTION_PROMPT = """Tu es un assistant dans un cabinet de kinésithérapie en France.
Voici la transcription d'un message laissé sur le répondeur du cabinet par un patient
qui demande une prise en charge, ainsi que les métadonnées de l'appel.

Transcription :
{transcription}

Numéro de téléphone de l'appelant : {telephone}
Date et heure du message : {date_message}

Extrais les informations au format JSON avec exactement ces clés :
- "nom" : nom de famille du patient (null si absent)
- "prenom" : prénom (null si absent)
- "pathologie" : motif ou pathologie mentionnée (null si absent)
  Regle : si le patient demande de l'ostéopathie (meme s'il dit « osteo », « ostéo » ou « ostéopathie »), mets exactement « Ostéopathie »
- "disponibilites" : disponibilités mentionnées (null si absent)
- "categorie" : classe de l'appel, à choisir parmi exactement :
  "rendez-vous" (demande de rendez-vous ou de prise en charge),
  "information" (question ou demande de renseignement),
  "administratif" (démarche administrative, certificat, renouvellement),
  "autre" (tout le reste) ; mets "rendez-vous" en cas de doute
- "commentaires" : toute autre information utile (chaîne vide sinon)
Ne devine jamais une information absente : mets null. Réponds uniquement par le JSON."""


@workflows.activity(name="extraire-informations")
async def extraire_informations(
    transcription: str,
    telephone: Optional[str],
    date_message: Optional[str],
) -> dict:
    from mistralai.client import Mistral

    api_key = os.environ.get("MISTRAL_API_KEY")
    client = Mistral(api_key=api_key) if api_key else Mistral()
    prompt = EXTRACTION_PROMPT.format(
        transcription=transcription,
        telephone=telephone or "inconnu",
        date_message=date_message or "inconnue",
    )
    response = client.chat.complete(
        model="mistral-small-latest",
        messages=[{"role": "user", "content": prompt}],
        response_format={"type": "json_object"},
    )
    raw = response.choices[0].message.content or "{}"
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return {}


@workflows.activity(name="enregistrer-patient")
async def enregistrer_patient(
    fiche: dict,
    transcription: str,
    metadata: dict,
) -> dict:
    import httpx

    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        raise ValueError("SUPABASE_URL et SUPABASE_SERVICE_KEY doivent être définis.")

    message_id = metadata.get("messageId") or ""
    headers = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
        "Prefer": "return=representation",
    }
    payload = {
        "nom": fiche.get("nom"),
        "prenom": fiche.get("prenom"),
        "telephone": fiche.get("telephone") or metadata.get("numero_appelant"),
        "pathologie": fiche.get("pathologie"),
        "disponibilites": fiche.get("disponibilites"),
        "categorie": fiche.get("categorie") or "rendez-vous",
        "date_demande": (metadata.get("date_message") or "")[:10] or None,
        "statut": "nouveau",
        "ajoute_par": "Agent vocal",
        "transcription": transcription,
        "message_id": message_id,
        "metadata_appel": json.dumps(metadata, ensure_ascii=False),
    }
    payload = {k: v for k, v in payload.items() if v is not None}
    async with httpx.AsyncClient(timeout=30) as http:
        reponse = await http.post(
            supabase_url + "/rest/v1/patients",
            headers=headers,
            json=payload,
        )
        if reponse.status_code >= 400:
            logger.error(
                "Supabase a refusé l'insertion : code=%s corps=%s",
                reponse.status_code, reponse.text[:500],
            )
        reponse.raise_for_status()
        if message_id:
            try:
                await http.post(
                    supabase_url + "/rest/v1/messages_traites",
                    headers=headers,
                    json={"message_id": message_id},
                )
            except Exception as erreur:
                logger.warning("Trace du message non enregistree : %s", erreur)
    logger.info("Patient enregistré depuis le message %s.", message_id)
    try:
        donnees = reponse.json()
    except Exception:
        return {}
    if isinstance(donnees, list) and donnees:
        donnees = donnees[0]
    return donnees if isinstance(donnees, dict) else {}


@workflows.activity(name="traiter-un-message")
async def traiter_un_message(entree: dict) -> dict:
    message_id = entree.get("messageId") or ""
    try:
        transcription = ""
        audio = {}
        try:
            audio = await charger_audio(entree.get("uid") or "")
        except Exception as erreur_audio:
            logger.warning("Audio du message %s indisponible : %s", message_id, erreur_audio)
        if isinstance(audio, dict) and audio.get("audio_base64"):
            transcription = await transcrire_audio(
                audio["audio_base64"],
                audio.get("attachmentName") or "message.wav",
            )
        fiche = await extraire_informations(
            transcription,
            entree.get("numero_appelant"),
            entree.get("date_message"),
        )
        fiche["telephone"] = fiche.get("telephone") or entree.get("numero_appelant")
        enregistre = await enregistrer_patient(fiche, transcription, entree)
        sms_envoye = False
        categorie = (enregistre.get("categorie") or "rendez-vous") if isinstance(enregistre, dict) else "rendez-vous"
        if (isinstance(enregistre, dict) and categorie == "rendez-vous" and enregistre.get("telephone") and enregistre.get("id")):
            logger.info("Accuse de reception differe a la file d'envoi manuelle (patient %s).", enregistre.get("id"))
        if isinstance(enregistre, dict) and enregistre.get("id") and isinstance(audio, dict) and audio.get("audio_base64"):
            try:
                url_audio = await stocker_audio(message_id, audio["audio_base64"])
                if url_audio:
                    await marquer_champs_patient(enregistre["id"], {"audio_url": url_audio})
                    logger.info("Audio du message %s stocke.", message_id)
            except Exception as erreur_audio:
                logger.warning("Audio non stocke : %s", erreur_audio)
        try:
            await maj_credits_sms()
        except Exception as erreur_credits:
            logger.warning("Mise a jour des credits impossible : %s", erreur_credits)
        await marquer_lu(entree.get("uid"))
        return {"messageId": message_id, "ok": True, "enregistre": bool(enregistre), "sms": sms_envoye}
    except Exception as error:
        logger.error("Échec du traitement du message %s : %s", message_id, error)
        return {"messageId": message_id, "ok": False, "erreur": str(error)}


@workflows.workflow.define(name="kine-voicemail-agent")
class VoicemailAgentWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: VoicemailInput) -> dict:
        try:
            await assurer_icone()
        except Exception as erreur_icone:
            logger.warning("Icone iOS non verifiee : %s", erreur_icone)
        entrees = await chercher_messages_vocaux()
        nouveaux = await filtrer_nouveaux(entrees)
        resultats = []
        for entree in nouveaux:
            resultats.append(await traiter_un_message(entree))
        relances = 0
        try:
            if await jour_semaine() == 0:
                relances = await rappel_hebdomadaire()
        except Exception as erreur:
            logger.error("Echec du rappel hebdomadaire : %s", erreur)
        return {
            "traites": sum(1 for r in resultats if r.get("ok")),
            "relances": relances,
            "erreurs": sum(1 for r in resultats if not r.get("ok")),
            "details": resultats,
        }
