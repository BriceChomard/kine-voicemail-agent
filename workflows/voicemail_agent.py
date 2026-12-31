"""Agent de traitement des messages vocaux du répondeur du cabinet.

Lit les e-mails de notification Free Mobile (vms@free-mobile.fr), télécharge
l'audio, le transcrit, en extrait les informations du patient et l'enregistre
dans la base Supabase de la liste d'attente.
"""

import base64
import json
import logging
import os
import re
import tempfile
from typing import Any, Optional

import mistralai.workflows as workflows
from mistralai.workflows.plugins.mistralai.connectors import (
    ConnectorClient,
    connector,
    uses_connectors,
)
from mistralai.workflows import Depends
from pydantic import BaseModel

logger = logging.getLogger(__name__)

GMAIL = connector("gmail")

LABEL_TRAITE = "Agent traite"
GMAIL_QUERY = "from:vms@free-mobile.fr -label:agent-traite"


class VoicemailInput(BaseModel):
    """Aucun paramètre nécessaire : l'agent découvre seul les nouveaux messages."""

    pass


def _as_dict(result: Any) -> dict:
    """Convertit une réponse d'outil en dictionnaire, quel que soit son format."""
    if result is None:
        return {}
    if isinstance(result, dict):
        return result
    if isinstance(result, str):
        try:
            parsed = json.loads(result)
            return parsed if isinstance(parsed, dict) else {"result": parsed}
        except json.JSONDecodeError:
            return {"result": result}
    if hasattr(result, "model_dump"):
        return result.model_dump()
    if hasattr(result, "to_dict"):
        return result.to_dict()
    try:
        return dict(result)
    except Exception:
        return {"result": str(result)}


async def _call_gmail(gmail: ConnectorClient, tool: str, arguments: dict) -> dict:
    response = await gmail.call_tool(tool_name=tool, arguments=arguments)
    return _as_dict(response)


@workflows.activity(name="lister-messages-vocaux")
async def lister_messages_vocaux(
    gmail: ConnectorClient = Depends(GMAIL),
) -> list:
    """Recherche les e-mails de notification non traités."""
    result = await _call_gmail(
        gmail,
        "search_threads",
        {"query": GMAIL_QUERY, "pageSize": 20, "_confirmationReason": "Recherche automatique des nouveaux messages vocaux."},
    )
    messages = []
    for thread in result.get("threads") or []:
        for message in thread.get("messages") or []:
            messages.append({"threadId": thread.get("id"), "messageId": message.get("id")})
    logger.info("Messages vocaux non traités trouvés : %d", len(messages))
    return messages


@workflows.activity(name="lire-message")
async def lire_message(
    thread_id: str,
    gmail: ConnectorClient = Depends(GMAIL),
) -> dict:
    """Lit un fil complet et extrait les métadonnées et la pièce jointe audio."""
    result = await _call_gmail(gmail, "get_thread", {"threadId": thread_id})
    thread = _as_dict(result)
    last = (thread.get("messages") or [{}])[-1]
    body = last.get("plaintextBody") or last.get("snippet") or ""
    caller = re.search(r"De\s*:\s*([0-9+ ]+)", body)
    pour = re.search(r"Pour\s*:\s*([0-9+ ]+)", body)
    le = re.search(r"Le\s*:\s*([\d\-: ]+)", body)
    duree = re.search(r"Duree?\s*:\s*(\d+)", body, re.IGNORECASE)
    attachment = None
    for att in last.get("attachments") or []:
        if not att.get("inline"):
            attachment = att
            break
    return {
        "messageId": last.get("id"),
        "corps": body.strip(),
        "numero_appelant": caller.group(1).strip() if caller else None,
        "numero_cabinet": pour.group(1).strip() if pour else None,
        "date_message": le.group(1).strip() if le else None,
        "duree_secondes": int(duree.group(1)) if duree else None,
        "attachmentId": (attachment or {}).get("id"),
        "attachmentPartId": (attachment or {}).get("partId"),
        "attachmentName": (attachment or {}).get("filename") or "message.wav",
    }


@workflows.activity(name="telecharger-audio")
async def telecharger_audio(
    message_id: str,
    attachment_id: str,
    part_id: Optional[str],
    file_name: str,
    gmail: ConnectorClient = Depends(GMAIL),
) -> str:
    """Télécharge la pièce jointe audio et l'écrit dans un fichier temporaire."""
    arguments = {"messageId": message_id, "attachmentId": attachment_id}
    if part_id:
        arguments["partId"] = part_id
    result = await _call_gmail(gmail, "get_attachment", arguments)
    data = result
    content = data.get("content")
    if not content:
        raise ValueError("Pièce jointe sans contenu récupérable.")
    path = os.path.join(tempfile.gettempdir(), (file_name or "message.wav").replace("/", "_"))
    with open(path, "wb") as handle:
        handle.write(base64.b64decode(content))
    return path


@workflows.activity(name="transcrire-audio")
async def transcrire_audio(audio_path: str) -> str:
    """Transcrit le message vocal avec le modèle Voxtral."""
    from mistralai.client import Mistral

    api_key = os.environ.get("MISTRAL_API_KEY")
    client = Mistral(api_key=api_key) if api_key else Mistral()
    with open(audio_path, "rb") as audio:
        transcription = client.audio.transcriptions.complete(
            model="voxtral-mini-transcribe-3",
            file={"file_name": os.path.basename(audio_path), "content": audio},
        )
    text = transcription.text if hasattr(transcription, "text") else str(transcription)
    logger.info("Transcription : %s", text[:200])
    return text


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
    """Insère la fiche patient dans Supabase, ou marque le message en doublon."""
    import httpx

    supabase_url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    supabase_key = os.environ.get("SUPABASE_SERVICE_KEY", "")
    if not supabase_url or not supabase_key:
        raise ValueError("SUPABASE_URL et SUPABASE_SERVICE_KEY doivent être définis.")

    message_id = metadata.get("messageId") or ""
    headers = {
        "apikey": supabase_key,
        "Authorization": "Bearer " + supabase_key,
        "Content-Type": "application/json",
        "Prefer": "return=minimal",
    }
    async with httpx.AsyncClient(timeout=30) as http:
        doublon = await http.post(
            supabase_url + "/rest/v1/rpc/message_deja_traite",
            headers=headers,
            json={"p_message_id": message_id},
        )
        if doublon.status_code == 200 and doublon.json() is True:
            logger.info("Message %s déjà traité, ignoré.", message_id)
            return False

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
        reponse = await http.post(
            supabase_url + "/rest/v1/patients",
            headers=headers,
            json=payload,
        )
        reponse.raise_for_status()
        logger.info("Patient enregistré depuis le message %s.", message_id)
        return True


@workflows.activity(name="marquer-traite")
async def marquer_traite(
    message_id: str,
    gmail: ConnectorClient = Depends(GMAIL),
) -> None:
    """Applique le libellé « Agent traite » pour ne plus revoir le message."""
    try:
        labels = await _call_gmail(gmail, "list_labels", {"pageSize": 50})
        label_id = None
        for label in labels.get("labels") or []:
            if (label.get("name") or "").strip().lower() == LABEL_TRAITE.lower():
                label_id = label.get("labelId") or label.get("id")
                break
        if not label_id:
            cree = await _call_gmail(
                gmail, "create_label", {"name": LABEL_TRAITE, "_confirmationReason": "Création du libellé de suivi automatique."}
            )
            label_id = cree.get("labelId") or cree.get("id")
        if label_id:
            await _call_gmail(
                gmail,
                "label_message",
                {"messageId": message_id, "labelId": label_id},
            )
    except Exception as error:
        logger.warning("Impossible d'étiqueter le message %s : %s", message_id, error)


@workflows.activity(name="traiter-un-message")
async def traiter_un_message(entry: dict, gmail: ConnectorClient = Depends(GMAIL)) -> dict:
    """Traite un message vocal complet, sans interrompre les autres en cas d'erreur."""
    message_id = entry.get("messageId") or ""
    try:
        metadata = await lire_message(entry["threadId"], gmail=gmail)
        audio_path = None
        transcription = ""
        if metadata.get("attachmentId"):
            audio_path = await telecharger_audio(
                metadata["messageId"],
                metadata["attachmentId"],
                metadata.get("attachmentPartId"),
                metadata.get("attachmentName") or "message.wav",
                gmail=gmail,
            )
            transcription = await transcrire_audio(audio_path)
        fiche = await extraire_informations(
            transcription,
            metadata.get("numero_appelant"),
            metadata.get("date_message"),
        )
        fiche["telephone"] = fiche.get("telephone") or metadata.get("numero_appelant")
        enregistre = await enregistrer_patient(fiche, transcription, metadata)
        await marquer_traite(message_id, gmail=gmail)
        if audio_path and os.path.exists(audio_path):
            os.remove(audio_path)
        return {"messageId": message_id, "ok": True, "enregistre": enregistre}
    except Exception as error:
        logger.error("Échec du traitement du message %s : %s", message_id, error)
        return {"messageId": message_id, "ok": False, "erreur": str(error)}


@workflows.workflow.define(name="kine-voicemail-agent")
@uses_connectors(GMAIL)
class VoicemailAgentWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: VoicemailInput) -> dict:
        messages = await lister_messages_vocaux()
        resultats = []
        for entry in messages:
            resultats.append(await traiter_un_message(entry))
        return {
            "traites": sum(1 for r in resultats if r.get("ok")),
            "erreurs": sum(1 for r in resultats if not r.get("ok")),
            "details": resultats,
        }
