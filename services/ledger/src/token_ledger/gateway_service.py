"""Language-agnostic OpenAI-compatible HTTP & SSE billing reverse proxy (`/gateway/v1/*`).

Allows any application, CLI, IDE, or agent framework (Go, Rust, Java, `curl`, Cursor, Continue,
LangChain, LlamaIndex, or unmodified `openai` SDKs) to point `OPENAI_BASE_URL` at
`http://<token-ledger>/gateway/v1` with `OPENAI_API_KEY=tl_live_<prefix>_<secret>`:

1. **Tenant Auth & Hierarchical Attribution:** Authenticates the tenant API key (`holds:write` +
   `usage:write`, or `admin:*` + `X-TokenLedger-Org-Id`), resolves `project_id`, `end_user_id`,
   `agent_run_id`, and `metadata` from optional `X-TokenLedger-*` headers.
2. **Pre-Flight Credit Hold:** Conservatively estimates worst-case token & GPU `compute_ms` budget
   from the request payload and places an atomic pre-flight hold (or enforces velocity/freeze rules
   on `$0.00` self-hosted OSS models) *before* contacting upstream inference.
3. **Zero-Buffering SSE & HTTP Forwarding:** Streams `text/event-stream` chunks directly as they
   arrive from upstream (`api.openai.com/v1`, vLLM, SGLang, Ollama `/v1`, Together, DeepSeek, Groq)
   without buffering the full response; auto-injects `stream_options.include_usage = true` on
   `/chat/completions`.
4. **Guaranteed Hold Release or Exact Settlement:** Releases the pre-flight hold immediately on
   upstream `4xx`/`5xx`, connect/read errors, or mid-stream client disconnects; settles exact
   disjoint token + wall-clock `compute_ms` cost on completion.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
import uuid
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse

import httpx
from fastapi.responses import Response, StreamingResponse

from token_ledger.attribution_service import lock_and_check_attribution_in_tx
from token_ledger.auth_service import (
    SCOPE_HOLDS_WRITE,
    SCOPE_USAGE_WRITE,
    AuthPrincipal,
)
from token_ledger.budget_service import check_budget_policies_in_tx
from token_ledger.db import Database
from token_ledger.errors import (
    EntityNotFoundError,
    InvalidRequestError,
    OrganizationFrozenError,
    UpstreamGatewayError,
)
from token_ledger.holds_service import HoldsService
from token_ledger.metering_service import MeteringService
from token_ledger.models import CreditHold, Organization
from token_ledger.money import nanos_to_usd_str, usd_to_nanos
from token_ledger.pricing_service import PricingService

logger = logging.getLogger(__name__)

VALID_GATEWAY_ENDPOINTS = ("chat/completions", "responses", "embeddings")


@dataclass(frozen=True)
class DisjointGatewayUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    reasoning_tokens: int = 0
    cache_creation_input_tokens: int = 0
    cache_read_input_tokens: int = 0
    embedding_tokens: int = 0
    request_id: str | None = None


def estimate_request_input_tokens(endpoint: str, payload: Mapping[str, Any]) -> int:
    """Conservatively estimate prompt/input tokens (~3 UTF-8 bytes/token + message framing)."""
    if endpoint == "chat/completions":
        messages = payload.get("messages")
        tools = payload.get("tools")
        raw = json.dumps({"m": messages, "t": tools}, ensure_ascii=False, separators=(",", ":"))
        msg_count = len(messages) if isinstance(messages, list) else 1
        return max(32, math.ceil(len(raw.encode("utf-8")) / 3.0) + 12 * msg_count)

    if endpoint == "responses":
        inp = payload.get("input")
        instr = payload.get("instructions")
        tools = payload.get("tools")
        raw = json.dumps(
            {"i": inp, "s": instr, "t": tools}, ensure_ascii=False, separators=(",", ":")
        )
        return max(32, math.ceil(len(raw.encode("utf-8")) / 3.0) + 16)

    # embeddings
    inp = payload.get("input", "")
    raw = json.dumps(inp, ensure_ascii=False, separators=(",", ":"))
    return max(8, math.ceil(len(raw.encode("utf-8")) / 3.0))


def extract_disjoint_gateway_usage(
    endpoint: str,
    response_obj: Mapping[str, Any] | None,
    *,
    fallback_input_tokens: int = 0,
    fallback_output_tokens: int = 0,
    default_request_id: str | None = None,
) -> DisjointGatewayUsage:
    """Normalize OpenAI / vLLM / DeepSeek / Responses / Embeddings usage into disjoint buckets."""
    if not response_obj:
        return DisjointGatewayUsage(
            input_tokens=max(0, fallback_input_tokens),
            output_tokens=max(0, fallback_output_tokens),
            request_id=default_request_id,
        )

    req_id_raw = (
        response_obj.get("id")
        or response_obj.get("response_id")
        or response_obj.get("request_id")
        or default_request_id
    )
    req_id = str(req_id_raw) if req_id_raw is not None else None
    usage = response_obj.get("usage")
    if not isinstance(usage, Mapping):
        return DisjointGatewayUsage(
            input_tokens=max(0, fallback_input_tokens),
            output_tokens=max(0, fallback_output_tokens),
            request_id=req_id,
        )

    if endpoint == "embeddings":
        prompt_tok = int(usage.get("prompt_tokens") or usage.get("total_tokens") or 0)
        return DisjointGatewayUsage(
            input_tokens=0,
            output_tokens=0,
            embedding_tokens=max(0, prompt_tok),
            request_id=req_id,
        )

    is_responses_shape = (
        endpoint == "responses"
        or response_obj.get("object") == "response"
        or ("input_tokens" in usage and "prompt_tokens" not in usage)
    )
    if is_responses_shape:
        raw_in = int(usage.get("input_tokens") or 0)
        raw_out = int(usage.get("output_tokens") or 0)
        in_det = usage.get("input_tokens_details")
        out_det = usage.get("output_tokens_details")
        cached = int(in_det.get("cached_tokens", 0) or 0) if isinstance(in_det, Mapping) else 0
        reasoning = (
            int(out_det.get("reasoning_tokens", 0) or 0) if isinstance(out_det, Mapping) else 0
        )
        return DisjointGatewayUsage(
            input_tokens=max(0, raw_in - cached),
            output_tokens=max(0, raw_out - reasoning),
            reasoning_tokens=max(0, reasoning),
            cache_read_input_tokens=max(0, cached),
            request_id=req_id,
        )

    prompt_total = int(usage.get("prompt_tokens") or 0)
    completion_total = int(usage.get("completion_tokens") or 0)
    p_det = usage.get("prompt_tokens_details")
    c_det = usage.get("completion_tokens_details")
    cached_read = int(
        (p_det.get("cached_tokens", 0) if isinstance(p_det, Mapping) else 0)
        or usage.get("prompt_cache_hit_tokens", 0)
        or 0
    )
    reasoning_tok = int(
        (c_det.get("reasoning_tokens", 0) if isinstance(c_det, Mapping) else 0)
        or usage.get("reasoning_tokens", 0)
        or 0
    )
    return DisjointGatewayUsage(
        input_tokens=max(0, prompt_total - cached_read),
        output_tokens=max(0, completion_total - reasoning_tok),
        reasoning_tokens=max(0, reasoning_tok),
        cache_read_input_tokens=max(0, cached_read),
        request_id=req_id,
    )


def _validate_upstream_base_url(raw_url: str) -> str:
    clean = raw_url.strip().rstrip("/")
    parsed = urlparse(clean)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise InvalidRequestError(
            "Upstream base URL must use http:// or https:// with a valid host."
        )
    return clean


class GatewayService:
    def __init__(
        self,
        db: Database,
        pricing: PricingService,
        holds: HoldsService,
        metering: MeteringService,
        *,
        upstream_base_url: str = "https://api.openai.com/v1",
        upstream_api_key: str | None = None,
        timeout_seconds: float = 120.0,
        allow_upstream_override: bool = True,
        default_max_output_tokens: int = 1024,
        default_hold_compute_ms: int = 30_000,
        http_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.db = db
        self.pricing = pricing
        self.holds = holds
        self.metering = metering
        self.upstream_base_url = _validate_upstream_base_url(upstream_base_url)
        self.upstream_api_key = upstream_api_key
        self.timeout_seconds = timeout_seconds
        self.allow_upstream_override = allow_upstream_override
        self.default_max_output_tokens = default_max_output_tokens
        self.default_hold_compute_ms = default_hold_compute_ms
        self.http_transport = http_transport

    def _create_http_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            timeout=self.timeout_seconds,
            transport=self.http_transport,
        )

    def _resolve_org_id(self, principal: AuthPrincipal, headers: Mapping[str, str]) -> str:
        principal.require_scope(SCOPE_HOLDS_WRITE)
        principal.require_scope(SCOPE_USAGE_WRITE)

        header_org = (headers.get("x-tokenledger-org-id") or "").strip() or None
        if principal.org_id is not None:
            if header_org is not None:
                principal.enforce_org(header_org)
            return principal.org_id

        if not header_org:
            raise InvalidRequestError(
                "Admin/root API keys must supply the 'X-TokenLedger-Org-Id' header on /gateway/v1/* "
                "(or authenticate with an org-scoped tl_live_... API key)."
            )
        return header_org

    def _resolve_target_url(self, endpoint: str, headers: Mapping[str, str]) -> str:
        override = (headers.get("x-tokenledger-upstream-url") or "").strip()
        if override:
            if not self.allow_upstream_override:
                raise InvalidRequestError(
                    "Per-request X-TokenLedger-Upstream-Url override is disabled by gateway policy."
                )
            base = _validate_upstream_base_url(override)
        else:
            base = self.upstream_base_url
        return f"{base}/{endpoint.lstrip('/')}"

    def _build_upstream_headers(self, incoming_headers: Mapping[str, str]) -> dict[str, str]:
        byok = (incoming_headers.get("x-upstream-api-key") or "").strip()
        token = byok or (self.upstream_api_key or "").strip() or "EMPTY"
        out: dict[str, str] = {
            "Content-Type": "application/json",
            "Accept": incoming_headers.get("accept") or "application/json",
            "Authorization": f"Bearer {token}",
        }
        org_hdr = (incoming_headers.get("openai-organization") or "").strip()
        if org_hdr:
            out["OpenAI-Organization"] = org_hdr
        proj_hdr = (incoming_headers.get("openai-project") or "").strip()
        if proj_hdr:
            out["OpenAI-Project"] = proj_hdr
        return out

    async def _precheck_zero_cost_admission(
        self,
        *,
        org_id: str,
        project_id: str | None,
        agent_run_id: str | None,
        agent_run_limit_nanos: int,
        estimated_tokens: int,
        as_of: datetime,
    ) -> None:
        lock_keys = [org_id]
        if project_id:
            lock_keys.append(f"proj:{project_id}")
        if agent_run_id:
            lock_keys.append(f"agent_run:{org_id}:{agent_run_id}")

        async with self.db.transaction(lock_keys=lock_keys) as session:
            org = await session.get(Organization, org_id)
            if org is None:
                raise EntityNotFoundError(f"Organization not found: {org_id}")
            if org.is_frozen:
                raise OrganizationFrozenError(f"Organization {org_id} is frozen.")
            await lock_and_check_attribution_in_tx(
                session,
                is_sqlite=self.db.is_sqlite,
                org_id=org_id,
                requested_nanos=0,
                project_id=project_id,
                agent_run_id=agent_run_id,
                agent_run_limit_nanos=agent_run_limit_nanos,
                enforce_caps=True,
            )
            await check_budget_policies_in_tx(
                session,
                org_id=org_id,
                project_id=project_id,
                requested_nanos=0,
                requested_tokens=estimated_tokens,
                requested_requests=1,
                as_of=as_of,
            )

    async def _safe_release_hold(self, hold_id: str, *, org_id: str, reason: str) -> None:
        try:
            await self.holds.release_hold(
                hold_id=hold_id,
                reason=reason,
                expected_org_id=org_id,
            )
        except Exception:
            logger.exception("Failed to release gateway hold %s (%s)", hold_id, reason)

    async def list_models_openai_format(self) -> dict[str, object]:
        versions = await self.pricing.list_versions()
        seen: set[str] = set()
        data: list[dict[str, object]] = []
        for pv in versions:
            if pv.effective_to is not None or pv.model in seen:
                continue
            seen.add(pv.model)
            data.append(
                {
                    "id": pv.model,
                    "object": "model",
                    "created": int(pv.effective_from.timestamp()),
                    "owned_by": pv.provider,
                    "billing_mode": pv.billing_mode,
                }
            )
        return {"object": "list", "data": data}

    async def proxy_openai_endpoint(
        self,
        *,
        endpoint: str,
        principal: AuthPrincipal,
        raw_body: bytes,
        headers: Mapping[str, str],
    ) -> Response:
        if endpoint not in VALID_GATEWAY_ENDPOINTS:
            raise InvalidRequestError(f"Unsupported gateway endpoint: {endpoint}")

        norm_headers = {k.lower(): v for k, v in headers.items()}
        org_id = self._resolve_org_id(principal, norm_headers)

        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise InvalidRequestError(f"Gateway request body must be valid JSON: {exc}") from exc
        if not isinstance(payload, dict):
            raise InvalidRequestError("Gateway request JSON root must be an object.")

        model = payload.get("model")
        if not isinstance(model, str) or not model.strip():
            raise InvalidRequestError("Gateway request JSON must specify a non-empty 'model'.")
        model = model.strip()

        is_stream = bool(payload.get("stream") is True)
        if is_stream and endpoint == "embeddings":
            raise InvalidRequestError("Streaming is not supported on /gateway/v1/embeddings.")

        project_id = (norm_headers.get("x-tokenledger-project-id") or "").strip() or None
        end_user_id = (norm_headers.get("x-tokenledger-end-user-id") or "").strip() or (
            str(payload["user"]).strip() if isinstance(payload.get("user"), str) else None
        )
        agent_run_id = (norm_headers.get("x-tokenledger-agent-run-id") or "").strip() or None
        deployment = (norm_headers.get("x-tokenledger-deployment") or "").strip() or "gateway-proxy"

        agent_limit_hdr = (norm_headers.get("x-tokenledger-agent-run-limit-usd") or "").strip()
        agent_run_limit_nanos = usd_to_nanos(agent_limit_hdr) if agent_limit_hdr else 0

        metadata: dict[str, Any] | None = None
        meta_hdr = (norm_headers.get("x-tokenledger-metadata") or "").strip()
        if meta_hdr:
            try:
                loaded_meta = json.loads(meta_hdr)
            except json.JSONDecodeError as exc:
                raise InvalidRequestError(f"Invalid X-TokenLedger-Metadata JSON: {exc}") from exc
            if not isinstance(loaded_meta, dict):
                raise InvalidRequestError("X-TokenLedger-Metadata must be a JSON object.")
            metadata = loaded_meta

        now = datetime.now(UTC)
        byok_hdr = (norm_headers.get("x-tokenledger-byok") or "").strip().lower()
        has_byok_upstream_key = bool((norm_headers.get("x-upstream-api-key") or "").strip())
        if byok_hdr in ("true", "1", "yes"):
            is_byok = True
        elif byok_hdr in ("false", "0", "no"):
            is_byok = False
        else:
            is_byok = has_byok_upstream_key

        pv, _ = await self.pricing.resolve_rate(model, now, org_id=org_id)

        est_in = estimate_request_input_tokens(endpoint, payload)
        if endpoint == "embeddings":
            max_out = 0
        else:
            raw_max_out = (
                payload.get("max_completion_tokens")
                or payload.get("max_output_tokens")
                or payload.get("max_tokens")
            )
            max_out = (
                max(1, int(raw_max_out))
                if isinstance(raw_max_out, int) and raw_max_out > 0
                else self.default_max_output_tokens
            )

        comp_hdr = (norm_headers.get("x-tokenledger-estimated-compute-ms") or "").strip()
        if comp_hdr:
            est_compute_ms = max(0, int(comp_hdr))
        elif pv.billing_mode in ("PER_SECOND", "HYBRID"):
            est_compute_ms = self.default_hold_compute_ms
        else:
            est_compute_ms = 0

        max_usd_hdr = (norm_headers.get("x-tokenledger-estimated-max-usd") or "").strip()
        if max_usd_hdr:
            estimated_nanos = usd_to_nanos(max_usd_hdr)
        else:
            _, est_bd = await self.pricing.estimate_cost(
                model,
                input_tokens=est_in,
                output_tokens=max_out,
                compute_ms=est_compute_ms,
                is_byok=is_byok,
                as_of=now,
                org_id=org_id,
            )
            estimated_nanos = est_bd.total_nanos

        idem_base = (
            norm_headers.get("idempotency-key") or norm_headers.get("x-request-id") or ""
        ).strip() or f"gw_{uuid.uuid4().hex[:18]}"
        est_total_tokens = est_in + max_out

        hold: CreditHold | None = None
        if estimated_nanos > 0:
            hold = await self.holds.place_hold(
                org_id=org_id,
                model=model,
                estimated_max_nanos=estimated_nanos,
                estimated_tokens=est_total_tokens,
                idempotency_key=f"gw_hold:{org_id}:{idem_base}",
                provider=pv.provider,
                deployment=deployment,
                project_id=project_id,
                end_user_id=end_user_id,
                agent_run_id=agent_run_id,
                agent_run_limit_nanos=agent_run_limit_nanos,
                is_byok=is_byok,
                metadata=metadata,
                now=now,
            )
        else:
            await self._precheck_zero_cost_admission(
                org_id=org_id,
                project_id=project_id,
                agent_run_id=agent_run_id,
                agent_run_limit_nanos=agent_run_limit_nanos,
                estimated_tokens=est_total_tokens,
                as_of=now,
            )

        forward_payload = dict(payload)
        if is_stream and endpoint == "chat/completions":
            existing_stream_opts = forward_payload.get("stream_options")
            merged_opts = (
                dict(existing_stream_opts) if isinstance(existing_stream_opts, dict) else {}
            )
            merged_opts.setdefault("include_usage", True)
            forward_payload["stream_options"] = merged_opts

        encoded_forward = json.dumps(forward_payload, separators=(",", ":")).encode("utf-8")
        target_url = self._resolve_target_url(endpoint, norm_headers)
        upstream_headers = self._build_upstream_headers(norm_headers)

        if not is_stream:
            return await self._handle_non_streaming(
                endpoint=endpoint,
                org_id=org_id,
                model=model,
                provider=pv.provider,
                deployment=deployment,
                project_id=project_id,
                end_user_id=end_user_id,
                agent_run_id=agent_run_id,
                agent_run_limit_nanos=agent_run_limit_nanos,
                is_byok=is_byok,
                metadata=metadata,
                idem_base=idem_base,
                est_in=est_in,
                hold=hold,
                target_url=target_url,
                upstream_headers=upstream_headers,
                encoded_forward=encoded_forward,
            )

        return await self._handle_streaming_sse(
            endpoint=endpoint,
            org_id=org_id,
            model=model,
            provider=pv.provider,
            deployment=deployment,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_nanos=agent_run_limit_nanos,
            is_byok=is_byok,
            metadata=metadata,
            idem_base=idem_base,
            est_in=est_in,
            hold=hold,
            target_url=target_url,
            upstream_headers=upstream_headers,
            encoded_forward=encoded_forward,
        )

    async def _handle_non_streaming(
        self,
        *,
        endpoint: str,
        org_id: str,
        model: str,
        provider: str,
        deployment: str,
        project_id: str | None,
        end_user_id: str | None,
        agent_run_id: str | None,
        agent_run_limit_nanos: int,
        is_byok: bool,
        metadata: dict[str, Any] | None,
        idem_base: str,
        est_in: int,
        hold: CreditHold | None,
        target_url: str,
        upstream_headers: dict[str, str],
        encoded_forward: bytes,
    ) -> Response:
        start_ns = time.perf_counter_ns()
        try:
            async with self._create_http_client() as client:
                upstream_resp = await client.post(
                    target_url,
                    content=encoded_forward,
                    headers=upstream_headers,
                )
        except httpx.HTTPError as exc:
            if hold is not None:
                await self._safe_release_hold(
                    hold.id, org_id=org_id, reason="gateway_upstream_transport_error"
                )
            raise UpstreamGatewayError(f"Upstream inference request failed: {exc}") from exc

        elapsed_ms = max(0, (time.perf_counter_ns() - start_ns) // 1_000_000)

        if upstream_resp.status_code >= 400:
            if hold is not None:
                await self._safe_release_hold(
                    hold.id,
                    org_id=org_id,
                    reason=f"gateway_upstream_http_{upstream_resp.status_code}",
                )
            resp_headers = {"X-TokenLedger-Org-Id": org_id}
            if hold is not None:
                resp_headers["X-TokenLedger-Hold-Id"] = hold.id
                resp_headers["X-TokenLedger-Hold-Released"] = "true"
            return Response(
                content=upstream_resp.content,
                status_code=upstream_resp.status_code,
                media_type=upstream_resp.headers.get("content-type", "application/json"),
                headers=resp_headers,
            )

        parsed_resp: dict[str, Any] | None = None
        try:
            loaded = json.loads(upstream_resp.content.decode("utf-8"))
            if isinstance(loaded, dict):
                parsed_resp = loaded
        except (UnicodeDecodeError, json.JSONDecodeError):
            parsed_resp = None

        usage = extract_disjoint_gateway_usage(
            endpoint,
            parsed_resp,
            fallback_input_tokens=est_in,
            default_request_id=idem_base,
        )
        settlement = await self.metering.ingest_usage(
            org_id=org_id,
            idempotency_key=f"gw_usage:{org_id}:{idem_base}",
            request_id=usage.request_id or idem_base,
            model=model,
            provider=provider,
            deployment=deployment,
            project_id=project_id,
            end_user_id=end_user_id,
            agent_run_id=agent_run_id,
            agent_run_limit_nanos=agent_run_limit_nanos,
            metadata=metadata,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            reasoning_tokens=usage.reasoning_tokens,
            cache_creation_input_tokens=usage.cache_creation_input_tokens,
            cache_read_input_tokens=usage.cache_read_input_tokens,
            embedding_tokens=usage.embedding_tokens,
            compute_ms=elapsed_ms,
            is_byok=is_byok,
            hold_id=hold.id if hold is not None else None,
        )

        resp_headers = {
            "X-TokenLedger-Org-Id": org_id,
            "X-TokenLedger-Event-Id": settlement.event.id,
            "X-TokenLedger-Cost-Nanos": str(settlement.event.computed_cost_nanos),
            "X-TokenLedger-Cost-Usd": nanos_to_usd_str(settlement.event.computed_cost_nanos),
            "X-TokenLedger-Byok": "true" if is_byok else "false",
        }
        if hold is not None:
            resp_headers["X-TokenLedger-Hold-Id"] = hold.id

        return Response(
            content=upstream_resp.content,
            status_code=upstream_resp.status_code,
            media_type=upstream_resp.headers.get("content-type", "application/json"),
            headers=resp_headers,
        )

    async def _handle_streaming_sse(
        self,
        *,
        endpoint: str,
        org_id: str,
        model: str,
        provider: str,
        deployment: str,
        project_id: str | None,
        end_user_id: str | None,
        agent_run_id: str | None,
        agent_run_limit_nanos: int,
        is_byok: bool,
        metadata: dict[str, Any] | None,
        idem_base: str,
        est_in: int,
        hold: CreditHold | None,
        target_url: str,
        upstream_headers: dict[str, str],
        encoded_forward: bytes,
    ) -> Response:
        client = self._create_http_client()
        req = client.build_request(
            "POST",
            target_url,
            content=encoded_forward,
            headers={**upstream_headers, "Accept": "text/event-stream"},
        )
        start_ns = time.perf_counter_ns()
        try:
            upstream_resp = await client.send(req, stream=True)
        except httpx.HTTPError as exc:
            await client.aclose()
            if hold is not None:
                await self._safe_release_hold(
                    hold.id, org_id=org_id, reason="gateway_upstream_stream_connect_error"
                )
            raise UpstreamGatewayError(f"Upstream SSE stream connect failed: {exc}") from exc

        if upstream_resp.status_code >= 400:
            err_body = await upstream_resp.aread()
            content_type = upstream_resp.headers.get("content-type", "application/json")
            status_code = upstream_resp.status_code
            await upstream_resp.aclose()
            await client.aclose()
            if hold is not None:
                await self._safe_release_hold(
                    hold.id,
                    org_id=org_id,
                    reason=f"gateway_upstream_http_{status_code}",
                )
            err_headers = {"X-TokenLedger-Org-Id": org_id}
            if hold is not None:
                err_headers["X-TokenLedger-Hold-Id"] = hold.id
                err_headers["X-TokenLedger-Hold-Released"] = "true"
            return Response(
                content=err_body,
                status_code=status_code,
                media_type=content_type,
                headers=err_headers,
            )

        stream_headers = {
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "X-TokenLedger-Org-Id": org_id,
            "X-TokenLedger-Byok": "true" if is_byok else "false",
        }
        if hold is not None:
            stream_headers["X-TokenLedger-Hold-Id"] = hold.id

        async def _sse_byte_stream() -> AsyncIterator[bytes]:
            line_buf = bytearray()
            last_usage_obj: dict[str, Any] | None = None
            stream_req_id: str | None = None
            saw_done_marker = False
            saw_error_event = False
            streamed_text_bytes = 0
            hold_resolved = False

            def _inspect_line(raw_line: bytes) -> None:
                nonlocal \
                    last_usage_obj, \
                    stream_req_id, \
                    saw_done_marker, \
                    saw_error_event, \
                    streamed_text_bytes
                line = raw_line.strip()
                if not line.startswith(b"data:"):
                    return
                data_bytes = line[5:].strip()
                if data_bytes == b"[DONE]":
                    saw_done_marker = True
                    return
                try:
                    evt = json.loads(data_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    return
                if not isinstance(evt, dict):
                    return

                if isinstance(evt.get("id"), str) and evt["id"]:
                    stream_req_id = evt["id"]

                evt_type = evt.get("type")
                if evt_type in ("error", "response.failed"):
                    saw_error_event = True
                    return

                if evt_type == "response.completed" and isinstance(evt.get("response"), dict):
                    resp_obj = evt["response"]
                    if isinstance(resp_obj.get("id"), str):
                        stream_req_id = resp_obj["id"]
                    last_usage_obj = resp_obj
                    saw_done_marker = True
                    return

                if isinstance(evt.get("usage"), dict) and evt["usage"]:
                    last_usage_obj = evt

                choices = evt.get("choices")
                if isinstance(choices, list):
                    for ch in choices:
                        if isinstance(ch, dict):
                            delta = ch.get("delta")
                            if isinstance(delta, dict) and isinstance(delta.get("content"), str):
                                streamed_text_bytes += len(delta["content"].encode("utf-8"))
                elif evt_type == "response.output_text.delta" and isinstance(evt.get("delta"), str):
                    streamed_text_bytes += len(evt["delta"].encode("utf-8"))

            try:
                async for chunk in upstream_resp.aiter_bytes():
                    if not chunk:
                        continue
                    line_buf.extend(chunk)
                    while True:
                        nl_idx = line_buf.find(b"\n")
                        if nl_idx < 0:
                            break
                        complete_line = bytes(line_buf[:nl_idx])
                        del line_buf[: nl_idx + 1]
                        _inspect_line(complete_line)
                    # Yield raw upstream SSE bytes immediately with zero full-response buffering
                    yield chunk

                if line_buf:
                    _inspect_line(bytes(line_buf))
                    line_buf.clear()

                if saw_error_event or (last_usage_obj is None and not saw_done_marker):
                    if hold is not None:
                        await asyncio.shield(
                            self._safe_release_hold(
                                hold.id,
                                org_id=org_id,
                                reason="gateway_stream_error_or_incomplete",
                            )
                        )
                        hold_resolved = True
                    return

                elapsed_ms = max(0, (time.perf_counter_ns() - start_ns) // 1_000_000)
                fallback_out = (
                    max(1, math.ceil(streamed_text_bytes / 4.0)) if streamed_text_bytes > 0 else 0
                )
                usage = extract_disjoint_gateway_usage(
                    endpoint,
                    last_usage_obj,
                    fallback_input_tokens=est_in,
                    fallback_output_tokens=fallback_out,
                    default_request_id=stream_req_id or idem_base,
                )
                await asyncio.shield(
                    self.metering.ingest_usage(
                        org_id=org_id,
                        idempotency_key=f"gw_usage:{org_id}:{idem_base}",
                        request_id=usage.request_id or idem_base,
                        model=model,
                        provider=provider,
                        deployment=deployment,
                        project_id=project_id,
                        end_user_id=end_user_id,
                        agent_run_id=agent_run_id,
                        agent_run_limit_nanos=agent_run_limit_nanos,
                        metadata=metadata,
                        input_tokens=usage.input_tokens,
                        output_tokens=usage.output_tokens,
                        reasoning_tokens=usage.reasoning_tokens,
                        cache_creation_input_tokens=usage.cache_creation_input_tokens,
                        cache_read_input_tokens=usage.cache_read_input_tokens,
                        compute_ms=elapsed_ms,
                        is_byok=is_byok,
                        hold_id=hold.id if hold is not None else None,
                    )
                )
                hold_resolved = True
            finally:
                try:
                    await upstream_resp.aclose()
                finally:
                    await client.aclose()
                if not hold_resolved and hold is not None:
                    await asyncio.shield(
                        self._safe_release_hold(
                            hold.id,
                            org_id=org_id,
                            reason="gateway_stream_interrupted",
                        )
                    )

        return StreamingResponse(
            _sse_byte_stream(),
            status_code=upstream_resp.status_code,
            media_type="text/event-stream",
            headers=stream_headers,
        )
