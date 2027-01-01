"""
Generateur de donnees synthetiques - Claims (dev uniquement).
Depose des fichiers JSON dans le Volume landing ; ne fait pas partie du pipeline.
Reproductible : le contenu d'un lot ne depend que de son numero.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
import logging
from pathlib import Path
import random
from typing import Any

logger = logging.getLogger(__name__)

FIRST_ID = 100_000
INITIAL_ROWS = 2000
INCREMENT_ROWS = 100
NEW_PER_BATCH = 80

_CLAIM_STATUSES = ["open", "closed", "pending", "OPEN", None]
_CLAIM_TYPES = ["auto", "habitation", "sante", "other", None]


def _claim_numbers(batch: int) -> list[int]:
    """Numeros de sinistres d'un lot : nouveaux, puis mises a jour d'anciens."""
    if batch == 0:
        numbers = [FIRST_ID + i for i in range(INITIAL_ROWS)]
    else:
        first_new = FIRST_ID + INITIAL_ROWS + (batch - 1) * NEW_PER_BATCH
        updates = random.Random(batch).sample(
            range(FIRST_ID, first_new), INCREMENT_ROWS - NEW_PER_BATCH
        )
        numbers = [first_new + i for i in range(NEW_PER_BATCH)] + updates

    # Doublons volontaires
    for i in range(50, len(numbers), 50):
        numbers[i] = numbers[i - 1]
    return numbers


def _build_claim(number: int, batch: int, position: int) -> dict[str, Any]:
    """Attributs stables selon le sinistre ; montant et statut selon le lot."""
    base = random.Random(number)
    change = random.Random(f"{number}-{batch}")

    incident = datetime(2024, 1, 1) + timedelta(days=base.randint(0, 600))
    report = incident + timedelta(days=base.randint(0, 30))

    amount: float | None = round(change.uniform(100, 50000), 2)
    if position % 30 == 0:
        amount = None
    elif position % 40 == 0:
        amount = -abs(amount or 0.0)
    elif position % 7 == 0:
        amount = 999_999.99

    return {
        "claim_id": f"CLM{number}",
        "policy_id": f"POL{base.randint(1000, 9999)}",
        "incident_date": incident.strftime("%Y-%m-%d"),
        "report_date": report.strftime("%Y-%m-%d"),
        "claim_amount": amount,
        "claim_status": change.choice(_CLAIM_STATUSES),
        "claim_type": base.choice(_CLAIM_TYPES),
        "customer_id": f"CUST{base.randint(10000, 99999)}",
    }


def generate_batch(batch: int) -> list[dict[str, Any]]:
    """Genere les sinistres du lot demande."""
    return [_build_claim(number, batch, i) for i, number in enumerate(_claim_numbers(batch))]


def write_next_batch(landing_path: str) -> str:
    """Ecrit le lot suivant dans le Volume landing et retourne le chemin du fichier."""
    landing = Path(landing_path)
    existing = [int(p.stem.removeprefix("batch_")) for p in landing.glob("batch_*.json")]
    batch = max(existing, default=-1) + 1

    target = landing / f"batch_{batch:04d}.json"
    content = "".join(json.dumps(claim) + "\n" for claim in generate_batch(batch))
    target.write_text(content, encoding="utf-8")
    logger.info("Lot %d depose : %s", batch, target)
    return str(target)
