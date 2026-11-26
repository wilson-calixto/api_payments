import json
import logging
import uuid

from payload import parse_payload

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def handler(event, context):
    logger.info("Receiving event: %s", json.dumps(event))

    body = parse_payload(event)
    required_fields = ("amount", "userId")

    if not body:
        raise ValueError("Invalid payload: a JSON object is required.")
    missing_fields = [
        field
        for field in required_fields
        if field not in body or body[field] is None or body[field] == ""
    ]
    if missing_fields:
        raise ValueError(
            "Invalid payload: missing required field(s): " + ", ".join(missing_fields)
        )

    amount = body.get("amount", 0)
    try:
        amount = float(amount)
    except (TypeError, ValueError) as exc:
        raise ValueError("Invalid payload: The field 'amount' must be numeric.") from exc

    logger.info("Validating order value: %s", amount)

    if amount <= 0:
        return {
            "status": "REJECTED",
            "amount": amount,
            "payment_id": str(uuid.uuid4()),
            "motivo": "Invalid order value",
        }

    return {
        "status": "APPROVED",
        "amount": amount,
        "payment_id": str(uuid.uuid4()),
    }
