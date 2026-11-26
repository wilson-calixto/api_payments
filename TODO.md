# TODO - 2026-11-26 11:53

Correção do erro `Type mismatch for key paymentId expected: S actual: M` em `record_payment.py`.

- [~] Validar os tipos que chegam no handler (`userId`, `resultado_validacao.payment_id`, `resultado_validacao.amount`, `resultado_pagamento.transaction_id`) e lançar exceção com log estruturado quando estiverem errados (pendente de validação manual)
- [~] Opção 2: manter `dynamodb.meta.client` e passar valores Python puros no `transact_write_items` (amount como `Decimal`), deixando o serializador do resource converter (pendente de validação manual)
- [~] Corrigir a dica de `ValidationError` em `CANCELLATION_HINTS` e remover os comentários do bloco alterado (pendente de validação manual)
- [~] Rodar os testes unitários existentes e um teste local do handler com DynamoDB mockado (pendente de validação manual)
