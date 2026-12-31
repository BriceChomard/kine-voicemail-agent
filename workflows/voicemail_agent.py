"""Agent de traitement des messages vocaux du répondeur du cabinet.

Lit les e-mails de notification Free Mobile (vms@free-mobile.fr) directement
dans Gmail via IMAP, dans le dossier « Projets Pro/Messagerie Répondeur Pro »,
télécharge l'audio, le transcrit avec Voxtral, extrait les informations du
patient et l'enregistre dans la base Supabase.
Les messages déjà enregistrés en base ne sont pas retraités.
"""

import asyncio
import base64
import email
import email.header
import imaplib
import json
import logging
import os
import re
import tempfile
from typing import Optional

import mistralai.workflows as workflows
from pydantic import BaseModel

logger = logging.getLogger(__name__)

EXPEDITEUR = "vms@free-mobile.fr"
MOTIF_DOSSIER = "Messagerie"


class VoicemailInput(BaseModel):
    """Aucun paramètre nécessaire : l'agent découvre seul les nouveaux messages."""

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


def _trouver_dossier(mail) -> Optional[bytes]:
    """Demande à Gmail la liste des dossiers et renvoie le nom brut du dossier des messages vocaux."""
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
        total = int(donnees[0] or b"0") if statut == "OK" else -1
        statut_s, donnees_s = mail.uid("search", None, '(FROM "' + EXPEDITEUR + '")')
        uids = (donnees_s[0] or b"").split()[-20:]
        logger.info(
            "Diagnostic boîte : compte=%s dossier=%s messages_dans_dossier=%d messages_de_lexpediteur=%d",
            address, dossier.decode("ascii", errors="replace"), total, len((donnees_s[0] or b"").split()),
        )
        entrees = []
        for uid in uids:
            statut, msg_donnees = mail.uid("fetch", uid, "(RFC822)")
            if statut != "OK" or not msg_donnees or not msg_donnees[0]:
                continue
            brut = msg_donnees[0][1]
            message = email.message_from_bytes(brut)
            corps = ""
            audio_nom = None
            audio_b64 = None
            for partie in message.walk():
                if partie.get_content_type() == "text/plain" and not corps:
                    charge = partie.get_payload(decode=True)
                    corps = charge.decode("utf-8", errors="replace") if charge else ""
                nom = _decoder(partie.get_filename())
                if nom and nom.lower().endswith(".wav") and audio_b64 is None:
                    charge = partie.get_payload(decode=True)
                    if charge:
                        audio_nom = nom
                        audio_b64 = base64.b64encode(charge).decode("ascii")
            appelant = re.search(r"De\s*:\s*([0-9+ ]+)", corps)
            pour = re.search(r"Pour\s*:\s*([0-9+ ]+)", corps)
            le = re.search(r"Le\s*:\s*([\d\-: ]+)", corps)
            duree = re.search(r"Duree?\s*:\s*(\d+)", corps, re.IGNORECASE)
            entrees.append({
                "uid": uid.decode("ascii"),
                "messageId": message.get("Message-ID") or uid.decode("ascii"),
                "corps": corps.strip(),
                "numero_appelant": appelant.group(1).strip() if appelant else None,
                "numero_cabinet": pour.group(1).strip() if pour else None,
                "date_message": le.group(1).strip() if le else None,
                "duree_secondes": int(duree.group(1)) if duree else None,
                "attachmentName": audio_nom,
                "audio_base64": audio_b64,
            })
        return entrees
    finally:
        try:
            mail.logout()
        except Exception:
            pass


@workflows.activity(name="chercher-messages-vocaux")
async def chercher_messages_vocaux() -> list:
    """Recherche tous les e-mails de notification et charge tout leur contenu."""
    entrees = await asyncio.to_thread(_chercher_messages_bloquant)
    logger.info("Messages vocaux trouvés dans la boîte : %d", len(entrees))
    return entrees


@workflows.activity(name="filtrer-nouveaux")
async def filtrer_nouveaux(entrees: list) -> list:
    """Ne garde que les messages dont l'identifiant n'est pas déjà en base."""
    import httpx

    if not entrees:
        return []
    supabase_url = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    if supabase_url and not supabase_url.startswith("http://") and not supabase_url.startswith("https://"):
        supabase_url = "https://" + supabase_url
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
    """Marque le message comme lu pour le distinguer visuellement."""
    await asyncio.to_thread(_marquer_lu_bloquant, uid)


@workflows.activity(name="transcrire-audio")
async def transcrire_audio(audio_base64: str, nom_fichier: str) -> str:
    """Écrit l'audio reçu dans un fichier temporaire et le transcrit avec Voxtral."""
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
- "disponibilites" : disponibilités mentionnées (null si absent)
- "commentaires" : toute autre information utile (chaîne vide sinon)
Ne devine jamais une information absente : mets null. Réponds uniquement par le JSON."""


@workflows.activity(name="extraire-informations")
async def extraire_informations(
    transcription: str,
    telephone: Optional[str],
    date_message: Optional[str],
) -> dict:
    """Extrait les champs structurés de la transcription."""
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
) -> bool:
    """Insère la fiche patient dans Supabase."""
    import httpx

    supabase_url = os.environ.get("SUPABASE_URL", "").strip().rstrip("/")
    if supabase_url and not supabase_url.startswith("http://") and not supabase_url.startswith("https://"):
        supabase_url = "https://" + supabase_url
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "").strip()
    if not supabase_url or not supabase_key:
        raise ValueError("SUPABASE_URL et SUPABASE_SERVICE_KEY doivent être définis.")

    message_id = metadata.get("messageId") or ""
    headers = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
        "Prefer": "return=minimal",
    }
    payload = {
        "nom": fiche.get("nom"),
        "prenom": fiche.get("prenom"),
        "telephone": fiche.get("telephone") or metadata.get("numero_appelant"),
        "pathologie": fiche.get("pathologie"),
        "disponibilites": fiche.get("disponibilites"),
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
        reponse.raise_for_status()
    logger.info("Patient enregistré depuis le message %s.", message_id)
    return True


@workflows.activity(name="traiter-un-message")
async def traiter_un_message(entree: dict) -> dict:
    """Traite un message vocal complet, sans interrompre les autres en cas d'erreur."""
    message_id = entree.get("messageId") or ""
    try:
        transcription = ""
        if entree.get("audio_base64"):
            transcription = await transcrire_audio(
                entree["audio_base64"],
                entree.get("attachmentName") or "message.wav",
            )
        fiche = await extraire_informations(
            transcription,
            entree.get("numero_appelant"),
            entree.get("date_message"),
        )
        fiche["telephone"] = fiche.get("telephone") or entree.get("numero_appelant")
        enregistre = await enregistrer_patient(fiche, transcription, entree)
        await marquer_lu(entree.get("uid"))
        return {"messageId": message_id, "ok": True, "enregistre": enregistre}
    except Exception as error:
        logger.error("Échec du traitement du message %s : %s", message_id, error)
        return {"messageId": message_id, "ok": False, "erreur": str(error)}


@workflows.workflow.define(name="kine-voicemail-agent")
class VoicemailAgentWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: VoicemailInput) -> dict:
        entrees = await chercher_messages_vocaux()
        nouveaux = await filtrer_nouveaux(entrees)
        resultats = []
        for entree in nouveaux:
            resultats.append(await traiter_un_message(entree))
        return {
            "traites": sum(1 for r in resultats if r.get("ok")),
            "erreurs": sum(1 for r in resultats if not r.get("ok")),
            "details": resultats,
        }
