"""ConfigManager local-file tests (AR-105)."""

import pytest

from scietex.service.config_reload import (
    ConfigSections,
    DeclarativeSections,
    read_local_config,
    write_local_config,
)

from ._helpers import build_manager, make_core, make_envelope


@pytest.mark.asyncio
async def test_apply_local_file_applies_persisted_snapshot(tmp_path):
    """A persisted ``config.yml`` applies as a revision-1 ``file`` source."""
    write_local_config(tmp_path / "config.yml", ConfigSections(core=make_core(task_timeout=9.0)))
    manager = build_manager(tmp_path, enabled=True)

    outcome = await manager.apply_local_file()

    assert outcome is not None
    assert outcome.applied is True
    assert manager.source == "file"
    assert manager.revision == 1


@pytest.mark.asyncio
async def test_apply_local_file_absent_file_returns_none(tmp_path):
    """No local file yields ``None`` (the caller skips logging)."""
    manager = build_manager(tmp_path, enabled=True)

    assert await manager.apply_local_file() is None


@pytest.mark.asyncio
async def test_apply_local_file_disabled_returns_none(tmp_path):
    """A disabled feature skips the file without logging an error."""
    write_local_config(tmp_path / "config.yml", ConfigSections(core=make_core()))
    manager = build_manager(tmp_path, enabled=False)

    assert await manager.apply_local_file() is None


@pytest.mark.asyncio
async def test_apply_local_file_invalid_file_returns_none(tmp_path):
    """An undecodable local file yields ``None`` rather than raising."""
    (tmp_path / "config.yml").write_bytes(b"not: [valid: yaml\n  base_config: broken")
    manager = build_manager(tmp_path, enabled=True)

    assert await manager.apply_local_file() is None


@pytest.mark.asyncio
async def test_apply_local_file_error_returns_none(tmp_path, monkeypatch):
    """A raising apply is caught and returns ``None`` (never propagates)."""
    write_local_config(tmp_path / "config.yml", ConfigSections(core=make_core()))
    manager = build_manager(tmp_path, enabled=True)

    async def boom(sections, *, source, trusted=False):
        raise RuntimeError("boom")

    monkeypatch.setattr(manager._reloader, "apply_declarative_sections", boom)

    assert await manager.apply_local_file() is None


@pytest.mark.asyncio
async def test_apply_local_file_after_remote_revision_applies(tmp_path):
    """A local snapshot still applies after a higher remote revision because
    ``reset()`` clears run-scoped replay state (AR-111)."""
    write_local_config(tmp_path / "config.yml", ConfigSections(core=make_core(task_timeout=9.0)))
    manager = build_manager(tmp_path, enabled=True)

    remote = await manager.apply_envelope(make_envelope(revision=5), source="remote")
    assert remote.applied is True
    assert manager.revision == 5

    manager.reset()

    outcome = await manager.apply_local_file()
    assert outcome is not None
    assert outcome.applied is True
    assert manager.source == "file"
    assert manager.revision == 1


@pytest.mark.asyncio
async def test_apply_local_file_with_signing_key_applies(tmp_path):
    """A local snapshot applies as a trusted unsigned envelope even when
    signing is enabled (the signature check is skipped for the trusted file)."""
    write_local_config(tmp_path / "config.yml", ConfigSections(core=make_core(task_timeout=9.0)))
    manager = build_manager(tmp_path, enabled=True, signing_key="secret")

    outcome = await manager.apply_local_file()

    assert outcome is not None
    assert outcome.applied is True
    assert manager.source == "file"
    assert manager.revision == 1


@pytest.mark.asyncio
async def test_write_local_round_trips_atomically(tmp_path):
    """``write_local`` writes a decodable snapshot of the applied patch that
    round-trips back."""
    manager = build_manager(tmp_path, enabled=True)
    await manager.apply_envelope(make_envelope(ConfigSections(core={"task_timeout": 9.0})), source="remote")

    outcome = manager.write_local()

    assert outcome.stored is True
    assert outcome.target == "disk"
    assert outcome.path == str(tmp_path / "config.yml")
    assert read_local_config(tmp_path / "config.yml") == DeclarativeSections(core={"task_timeout": 9.0}, services={})
    assert [entry.name for entry in tmp_path.iterdir()] == ["config.yml"]
