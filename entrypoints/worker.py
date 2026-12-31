"""Point d'entrée du worker : enregistre les workflows et écoute les exécutions."""

import asyncio

import mistralai.workflows as workflows

from workflows.voicemail_agent import VoicemailAgentWorkflow


async def main() -> None:
    await workflows.run_worker([VoicemailAgentWorkflow])


if __name__ == "__main__":
    asyncio.run(main())
