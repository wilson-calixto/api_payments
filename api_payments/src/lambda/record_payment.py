"""Persist the approved payment and its domain event atomically.

The event id is deterministic so Step Functions retries cannot create a second
payment or a second audit record.
"""
import json
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

from payload import parse_payload

dynamodb = boto3.resource("dynamodb")

# CancellationReasons is positional and follows the TransactItems order below,
# so this tuple is what turns "item[1]" into something readable in the logs.
WRITE_ITEMS = ("PaymentTransactions", "PaymentEvents")

CANCELLATION_HINTS = {
    "ConditionalCheckFailed": (
        "  the write condition failed. When it occurs in the last item, the transaction "
        "has already been confirmed before (retry idempotent). In the other cases, the item exists "
        "or the status/event does not conform to the condition."
    ),
    "ValidationError": (
        "Some value is invalid for the table schema (invalid key type, "
        "empty string in key, invalid number or malformed expression)."
    ),
    "TransactionConflict": (
        "Another transaction modified the same items simultaneously. Reprocess."
    ),
    "ProvisionedThroughputExceeded": (
        "Table throughput exceeded. Reprocess with backoff."
    ),
    "ThrottlingError": "Request limited by DynamoDB. Reprocess with backoff.",
    "ItemCollectionSizeLimitExceeded": (
        "An item collection for this key exceeded the 10 GB limit of DynamoDB."
    ),
    "None": "DynamoDB did not detail this item (normal when another item cancelled).",
}


def _log(level, message, **fields):
    """Emit one JSON line so CloudWatch Logs Insights can query by field."""
    payload = {"message": message, **fields}
    logger.log(level, json.dumps(payload, default=str))


def _describe_cancellation(reasons):
    """Turn positional DynamoDB cancellation reasons into readable entries."""
    details = []
    for index, reason in enumerate(reasons):
        code = reason.get("Code") or "None"
        details.append(
            {
                "write": (
                    WRITE_ITEMS[index]
                    if index < len(WRITE_ITEMS)
                    else f"TransactItems[{index}]"
                ),
                "code": code,
                "detail": reason.get("Message"),
                "hint": CANCELLATION_HINTS.get(code),
            }
        )
    return details


class InvalidPaymentInputError(ValueError):
    pass


def _type_name(value):
    return type(value).__name__


def _check_non_empty_string(errors, field, value):
    if not isinstance(value, str):
        errors.append(
            {"field": field, "expected": "str", "received": _type_name(value), "value": value}
        )
    elif not value.strip():
        errors.append(
            {"field": field, "expected": "non-empty str", "received": "empty str", "value": value}
        )


def _check_amount(errors, field, value):
    if isinstance(value, bool) or not isinstance(value, (int, float, Decimal)):
        errors.append(
            {"field": field, "expected": "number", "received": _type_name(value), "value": value}
        )
        return
    amount = Decimal(str(value))
    if not amount.is_finite():
        errors.append(
            {"field": field, "expected": "finite number", "received": str(amount), "value": value}
        )
    elif amount <= 0:
        errors.append(
            {"field": field, "expected": "number > 0", "received": str(amount), "value": value}
        )


def _validate_state(state, context):
    errors = []
    validation = state.get("resultado_validacao")
    payment = state.get("resultado_pagamento")

    _check_non_empty_string(errors, "userId", state.get("userId"))

    if not isinstance(validation, dict):
        errors.append(
            {
                "field": "resultado_validacao",
                "expected": "dict",
                "received": _type_name(validation),
                "value": validation,
            }
        )
    else:
        _check_non_empty_string(
            errors, "resultado_validacao.payment_id", validation.get("payment_id")
        )
        _check_amount(errors, "resultado_validacao.amount", validation.get("amount"))

    if not isinstance(payment, dict):
        errors.append(
            {
                "field": "resultado_pagamento",
                "expected": "dict",
                "received": _type_name(payment),
                "value": payment,
            }
        )
    else:
        _check_non_empty_string(
            errors, "resultado_pagamento.transaction_id", payment.get("transaction_id")
        )

    if errors:
        _log(
            logging.ERROR,
            "Invalid input types for payment persistence",
            invalidFields=errors,
            receivedKeys=sorted(state.keys()),
            lambdaRequestId=getattr(context, "aws_request_id", None),
        )
        fields = ", ".join(error["field"] for error in errors)
        raise InvalidPaymentInputError(f"Invalid input for record_payment: {fields}")

    return validation, payment


def handler(event, context):
    state = parse_payload(event)
    validation, payment = _validate_state(state, context)
    payment_id = validation["payment_id"]
    transaction_id = payment["transaction_id"]
    user_id = state["userId"]
    event_id = f"PAYMENT_APPROVED#{payment_id}"
    now = datetime.now(timezone.utc).isoformat()
    amount = Decimal(str(validation["amount"]))
    context_fields = {
        "paymentId": payment_id,
        "transactionId": transaction_id,
        "eventId": event_id,
        "userId": user_id,
        "amount": str(amount),
        "lambdaRequestId": getattr(context, "aws_request_id", None),
    }
    _log(
        logging.INFO,
        "Persisting approved payment",
        transactionsTable=os.environ["TRANSACTIONS_TABLE_NAME"],
        eventsTable=os.environ["PAYMENT_EVENTS_TABLE_NAME"],
        **context_fields,
    )
    try:
        dynamodb.meta.client.transact_write_items(
            TransactItems=[
                {
                    "Put": {
                        "TableName": os.environ["TRANSACTIONS_TABLE_NAME"],
                        "Item": {
                            "paymentId": payment_id,
                            "status": "APPROVED",
                            "transactionId": transaction_id,
                            "amount": amount,
                            "userId": user_id,
                            "approvedAt": now,
                            "updatedAt": now,
                        },
                        "ConditionExpression": "attribute_not_exists(paymentId)",
                    }
                },
                {
                    "Put": {
                        "TableName": os.environ["PAYMENT_EVENTS_TABLE_NAME"],
                        "Item": {
                            "eventId": event_id,
                            "eventType": "PAYMENT_APPROVED",
                            "paymentId": payment_id,
                            "transactionId": transaction_id,
                            "occurredAt": now,
                        },
                        "ConditionExpression": "attribute_not_exists(eventId)",
                    }
                },
            ]
        )
    except ClientError as exc:
        error = exc.response.get("Error", {})
        error_code = error.get("Code", "Unknown")
        dynamo_request_id = exc.response.get("ResponseMetadata", {}).get("RequestId")
        error_fields = {
            **context_fields,
            "dynamoRequestId": dynamo_request_id,
            "errorCode": error_code,
            "errorMessage": error.get("Message"),
            "httpStatus": exc.response.get("ResponseMetadata", {}).get(
                "HTTPStatusCode"
            ),
        }

        if error_code != "TransactionCanceledException":
            _log(logging.ERROR, "DynamoDB write failed", **error_fields)
            raise

        reasons = _describe_cancellation(
            exc.response.get("CancellationReasons", [])
        )
        _log(
            logging.ERROR,
            "DynamoDB transaction cancelled",
            cancellationReasons=reasons or "not provided by DynamoDB",
            **error_fields,
        )
        existing = dynamodb.Table(os.environ["PAYMENT_EVENTS_TABLE_NAME"]).get_item(
            Key={"eventId": event_id}, ConsistentRead=True
        ).get("Item")
        if not existing:
            _log(
                logging.ERROR,
                "No committed event found: this is a real failure, propagating",
                cancellationReasons=reasons,
                **context_fields,
            )
            raise
        _log(
            logging.INFO,
            "Event already committed by a previous attempt: treating as success",
            cancellationReasons=reasons,
            **context_fields,
        )

    _log(
        logging.INFO,
        "Approved payment confirmed in the ledger, proceeding to notification",
        storedEventId=event_id,
        **context_fields,
    )
    return {
        "status": "APPROVED",
        "payment_id": payment_id,
        "transaction_id": transaction_id,
        "event_id": event_id,
    }
