"""Tests for Coupa OAuth scope resolution."""

from types import SimpleNamespace
from unittest.mock import MagicMock

from tap_coupa.auth import (
    collect_required_oauth_scopes,
    format_forbidden_api_error,
    resolve_oauth_scope,
)


def _stream(name, selected=False, has_children=False, parent=None):
    stream = MagicMock()
    stream.name = name
    stream.selected = selected
    stream.has_selected_descendents = has_children
    stream.parent_stream_type = parent
    return stream


def test_resolve_scope_merges_suppliers_when_stream_selected():
    tap = SimpleNamespace(
        config={"scope": "core.common.read core.invoice.read"},
        streams={
            "invoices": _stream("invoices", selected=True),
            "suppliers": _stream("suppliers", selected=True),
        },
    )
    scope = resolve_oauth_scope(tap)
    assert "core.supplier.read" in scope.split()
    assert "core.invoice.read" in scope.split()


def test_resolve_scope_invoices_only_uses_config_without_supplier():
    tap = SimpleNamespace(
        config={"scope": "core.common.read core.invoice.read"},
        streams={"invoices": _stream("invoices", selected=True)},
    )
    assert resolve_oauth_scope(tap) == "core.common.read core.invoice.read"


def test_resolve_scope_reads_related_scopes_config():
    tap = SimpleNamespace(
        config={"related_scopes": "core.common.read core.invoice.read"},
        streams={"invoices": _stream("invoices", selected=True)},
    )
    assert resolve_oauth_scope(tap) == "core.common.read core.invoice.read"


def test_unset_config_scope_uses_mapping_only():
    tap = SimpleNamespace(
        config={},
        streams={
            "invoices": _stream("invoices", selected=True),
            "suppliers": _stream("suppliers", selected=False),
        },
    )
    assert resolve_oauth_scope(tap) == "core.common.read core.invoice.read"


def test_unset_config_suppliers_only_omits_invoice_scope():
    tap = SimpleNamespace(
        config={},
        streams={"suppliers": _stream("suppliers", selected=True)},
    )
    scope = resolve_oauth_scope(tap).split()
    assert "core.supplier.read" in scope
    assert "core.invoice.read" not in scope


def test_forbidden_error_hints_missing_supplier_scope():
    msg = format_forbidden_api_error(
        403,
        "Forbidden",
        "suppliers",
        "https://example.coupahost.com/api/suppliers?limit=50",
        "",
        "core.common.read core.invoice.read",
    )
    assert "core.supplier.read" in msg
    assert "catalog" in msg.lower()


def test_child_stream_adds_parent_invoice_scope():
    parent = SimpleNamespace(name="invoices")
    tap = SimpleNamespace(
        config={},
        streams={"invoice_scans": _stream("invoice_scans", selected=True, parent=parent)},
    )
    assert "core.invoice.read" in collect_required_oauth_scopes(tap)