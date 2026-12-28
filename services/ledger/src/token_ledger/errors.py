"""Domain errors for TokenLedger with deterministic HTTP semantics."""

from __future__ import annotations


class TokenLedgerError(Exception):
    status_code: int = 400
    error_code: str = "ledger_error"

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class InvalidRequestError(TokenLedgerError, ValueError):
    status_code = 400
    error_code = "invalid_request"


class PricingConflictError(TokenLedgerError):
    status_code = 409
    error_code = "pricing_interval_conflict"


class UnbalancedEntryError(TokenLedgerError):
    status_code = 500
    error_code = "unbalanced_journal_entry"


class EntityNotFoundError(TokenLedgerError):
    status_code = 404
    error_code = "not_found"


class IdempotencyConflictError(TokenLedgerError):
    status_code = 409
    error_code = "idempotency_conflict"


class InsufficientCreditsError(TokenLedgerError):
    status_code = 402
    error_code = "insufficient_credits"


class SpendCapExceededError(TokenLedgerError):
    status_code = 402
    error_code = "spend_cap_exceeded"


class VelocityLimitExceededError(TokenLedgerError):
    status_code = 429
    error_code = "velocity_limit_exceeded"


class OrganizationFrozenError(TokenLedgerError):
    status_code = 403
    error_code = "organization_frozen"


class InvalidHoldStateError(TokenLedgerError):
    status_code = 409
    error_code = "invalid_hold_state"


class HoldOwnershipError(TokenLedgerError):
    status_code = 403
    error_code = "hold_org_mismatch"


class ProjectOwnershipError(TokenLedgerError):
    status_code = 403
    error_code = "project_org_mismatch"


class ProjectFrozenError(TokenLedgerError):
    status_code = 403
    error_code = "project_frozen"


class UnauthorizedError(TokenLedgerError):
    status_code = 401
    error_code = "unauthorized"


class ForbiddenError(TokenLedgerError):
    status_code = 403
    error_code = "insufficient_scope"


class TenantIsolationError(TokenLedgerError):
    status_code = 403
    error_code = "tenant_isolation_violation"


class DemoDisabledError(TokenLedgerError):
    status_code = 403
    error_code = "demo_endpoints_disabled"


class WebhookSignatureError(TokenLedgerError):
    status_code = 401
    error_code = "invalid_webhook_signature"


class PricingNotFoundError(TokenLedgerError):
    status_code = 404
    error_code = "pricing_not_found"


class UpstreamGatewayError(TokenLedgerError):
    status_code = 502
    error_code = "upstream_gateway_error"


class CheckpointConflictError(TokenLedgerError):
    status_code = 409
    error_code = "checkpoint_conflict"


class MigrationChecksumMismatchError(TokenLedgerError):
    status_code = 409
    error_code = "migration_checksum_mismatch"


class PartitionSafetyError(TokenLedgerError):
    status_code = 409
    error_code = "partition_safety_violation"


class InvoiceConflictError(TokenLedgerError):
    status_code = 409
    error_code = "invoice_period_conflict"


class InvalidInvoiceStateError(TokenLedgerError):
    status_code = 409
    error_code = "invalid_invoice_state"
