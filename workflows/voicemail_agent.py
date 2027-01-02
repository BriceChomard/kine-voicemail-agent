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
    test_rappel_telephone: Optional[str] = None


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
        statut_s, donnees_s = mail.uid("search", None, '(FROM "' + EXPEDITEUR + '" UNSEEN)')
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
    expediteur = None
    try:
        liste_expediteurs = await asyncio.to_thread(_ovh_appeler, "GET", "/sms/" + service + "/senders")
        if isinstance(liste_expediteurs, list):
            for candidat in liste_expediteurs:
                nom = candidat.get("sender") if isinstance(candidat, dict) else (candidat if isinstance(candidat, str) else None)
                if not nom:
                    continue
                try:
                    details = await asyncio.to_thread(_ovh_appeler, "GET", "/sms/" + service + "/senders/" + nom)
                    statut = details.get("status") if isinstance(details, dict) else "inconnu"
                    logger.info("Expediteur OVH %s : statut %s", nom, statut)
                    if statut == "enable":
                        expediteur = nom
                        break
                except Exception as erreur_detail:
                    logger.warning("Detail de l'expediteur %s indisponible : %s", nom, erreur_detail)
    except Exception as erreur_expediteurs:
        logger.warning("Liste des expediteurs OVH indisponible : %s", erreur_expediteurs)
    corps = {"message": message, "receivers": [destinataire], "noStopClause": True}
    if expediteur:
        corps["sender"] = expediteur
        logger.info("Expeditteur OVH utilise : %s", expediteur)
    else:
        corps["senderForResponse"] = True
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
    url_publique = supabase_url + "/storage/v1/object/public/" + BUCKET_AUDIO + "/icon-ios-v4.png"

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
                supabase_url + "/storage/v1/object/" + BUCKET_AUDIO + "/icon-ios-v4.png",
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


@workflows.activity(name="heure-paris")
async def heure_paris() -> int:
    return _maintenant().hour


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
        reponse = await http.get(
            supabase_url + "/rest/v1/patients?select=id,telephone,token,dernier_rappel_le,rappels_envoyes,confirmation_le&statut=not.in.(traite,retire)&telephone=not.is.null",
            headers=entetes,
        )
        reponse.raise_for_status()
        a_relancer = reponse.json() or []
    envoyes = 0
    for patient in a_relancer:
        if not patient.get("telephone") or not patient.get("id"):
            continue
        dernier = patient.get("dernier_rappel_le")
        if dernier:
            try:
                age_jours = (_maintenant() - datetime.fromisoformat(str(dernier).replace("Z", "+00:00"))).days
            except Exception:
                age_jours = 999
        else:
            age_jours = 999
        if age_jours < 15:
            continue
        base = int(patient.get("rappels_envoyes") or 0)
        confirmation = patient.get("confirmation_le")
        if confirmation:
            try:
                date_conf = datetime.fromisoformat(str(confirmation).replace("Z", "+00:00"))
                date_dernier = datetime.fromisoformat(str(dernier).replace("Z", "+00:00")) if dernier else None
                if date_dernier is None or date_conf > date_dernier:
                    base = 0
            except Exception:
                pass
        lien = LIEN_CONFIRMATION + "?t=" + str(patient.get("token") or "")
        try:
            if await envoyer_sms(patient["telephone"], MESSAGE_RAPPEL.format(lien=lien)):
                compteur = base + 1
                champs = {"dernier_rappel_le": _maintenant().isoformat(), "rappels_envoyes": compteur}
                if compteur >= 3:
                    champs["statut"] = "retire"
                await marquer_champs_patient(patient["id"], champs)
                envoyes += 1
                if compteur >= 3:
                    logger.info("Patient %s retire de la liste d'attente : trois rappels sans confirmation.", patient.get("id"))
        except Exception as erreur_rappel:
            logger.warning("Rappel OVH impossible pour le patient %s : %s", patient.get("id"), erreur_rappel)
    try:
        await maj_credits_sms()
    except Exception as erreur_credits:
        logger.warning("Mise a jour des credits impossible : %s", erreur_credits)
    logger.info("Rappels OVH envoyes (cadence 15 jours) : %d", envoyes)
    return envoyes


@workflows.activity(name="rappel-test")
async def rappel_test(numero: str) -> dict:
    import httpx

    numero_nettoye = "".join(c for c in (numero or "") if c.isdigit() or c == "+")
    if not numero_nettoye:
        return {"ok": False, "erreur": "numero manquant"}
    supabase_url = _url_supabase()
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        return {"ok": False, "erreur": "configuration Supabase manquante"}
    entetes = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(timeout=30) as http:
        reponse = await http.get(
            supabase_url + "/rest/v1/patients?telephone=eq." + numero_nettoye + "&order=created_at.desc&limit=1",
            headers=entetes,
        )
        reponse.raise_for_status()
        liste = reponse.json() or []
    if not liste:
        return {"ok": False, "erreur": "aucune fiche pour ce numero"}
    patient = liste[0]
    lien = LIEN_CONFIRMATION + "?t=" + str(patient.get("token") or "")
    message = MESSAGE_RAPPEL.format(lien=lien)
    envoye = await envoyer_sms(patient.get("telephone"), message)
    if envoye:
        try:
            await maj_credits_sms()
        except Exception:
            pass
    return {"ok": bool(envoye), "patient": patient.get("id"), "message": message}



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
        "statut": "attente",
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
            try:
                sms_envoye = await envoyer_sms(enregistre.get("telephone"), MESSAGE_ACCUSE)
                if sms_envoye:
                    await marquer_champs_patient(enregistre["id"], {"accuse_envoye_le": _maintenant().isoformat()})
                    logger.info("Accuse de reception OVH envoye (patient %s).", enregistre.get("id"))
                else:
                    logger.warning("Accuse OVH non envoye (service ou numero manquant) : patient %s", enregistre.get("id"))
            except Exception as erreur_sms:
                logger.error("Echec de l'accuse OVH (patient %s) : %s", enregistre.get("id"), erreur_sms)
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
        deja_traites = [
            entree_deja for entree_deja in entrees
            if entree_deja.get("messageId") not in {n.get("messageId") for n in nouveaux}
        ]
        for entree_deja in deja_traites:
            if not entree_deja.get("uid"):
                continue
            try:
                await marquer_lu(entree_deja["uid"])
                logger.info("Message deja traite marque lu : %s", entree_deja.get("messageId"))
            except Exception as erreur_lu:
                logger.warning("Marquage lu du message %s impossible : %s", entree_deja.get("messageId"), erreur_lu)
        resultats = []
        for entree in nouveaux:
            resultats.append(await traiter_un_message(entree))
        relances = 0
        try:
            if await jour_semaine() == 0 and await heure_paris() >= 8 and await heure_paris() < 12:
                relances = await rappel_hebdomadaire()
        except Exception as erreur:
            logger.error("Echec du rappel hebdomadaire : %s", erreur)
        test_numero = getattr(input, "test_rappel_telephone", None)
        if test_numero:
            try:
                resultat_test = await rappel_test(test_numero)
                logger.info("Test de rappel vers %s : %s", test_numero, json.dumps(resultat_test, ensure_ascii=False)[:300])
            except Exception as erreur_test:
                logger.error("Echec du test de rappel : %s", erreur_test)
        return {
            "traites": sum(1 for r in resultats if r.get("ok")),
            "relances": relances,
            "erreurs": sum(1 for r in resultats if not r.get("ok")),
            "details": resultats,
        }
