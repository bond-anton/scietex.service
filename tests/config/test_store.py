"""ConfigManager store tests (AR-105)."""

import msgspec
import pytest

from scietex.service import config_manager as config_manager_module
from scietex.service.config_reload import (
    CONFIG_SOURCE_NOT_CONFIGURED,
    CONFIG_SOURCE_UNAVAILABLE,
    CONFIG_STORE_FAILED,
    REMOTE_CONFIG_DISABLED,
    ConfigSections,
    decode_config_envelope,
    read_local_config,
)

from ._helpers import FakeConfigSource, build_manager, make_envelope

DEMO_SECTION = "demo"


class DemoSettings(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """A minimal section, enough to prove L1-only keys stay out of a store."""

    batch_size: int = 100
    greeting: str = "hello"


@pytest.mark.asyncio
async def test_store_disk_writes_local_file(tmp_path):
    """``config:store`` to disk writes ``<conf_dir>/config.yml``."""
    manager = build_manager(tmp_path, enabled=True)
    await manager.apply_envelope(make_envelope(ConfigSections(core={"task_timeout": 9.0})), source="remote")

    outcome = await manager.store_config("disk")

    assert outcome.stored is True
    assert (tmp_path / "config.yml").exists()


@pytest.mark.asyncio
async def test_store_disk_without_apply_leaves_file_untouched(tmp_path):
    """A disk store with no applied config is a no-op: it must not create or
    erase ``config.yml`` (an empty file would wipe the startup cache)."""
    path = tmp_path / "config.yml"
    path.write_text("core:\n  task_timeout: 9.0\n")
    before = path.read_bytes()
    manager = build_manager(tmp_path, enabled=True)

    outcome = await manager.store_config("disk")

    assert outcome.stored is True
    assert path.read_bytes() == before


@pytest.mark.asyncio
async def test_store_disk_round_trips_merged_patch(tmp_path):
    """The stored file carries the applied patch view, not the resolved snapshot.

    Apply a partial core patch, store to disk, then read the file back: the
    persisted ``core`` must contain exactly the explicitly-set keys (the patch),
    so a store→restart cycle preserves which keys were set rather than pinning
    every resolved value.
    """
    manager = build_manager(tmp_path, enabled=True)
    await manager.apply_envelope(make_envelope(ConfigSections(core={"task_timeout": 9.0})), source="remote")

    outcome = await manager.store_config("disk")

    assert outcome.stored is True
    stored = read_local_config(tmp_path / "config.yml")
    assert stored is not None
    assert stored.core == {"task_timeout": 9.0}


@pytest.mark.asyncio
async def test_store_remote_publishes_to_source(tmp_path):
    """``config:store`` to remote publishes to the attached source."""
    manager = build_manager(tmp_path, enabled=True)
    source = FakeConfigSource()
    manager.attach_source(source)

    outcome = await manager.store_config("remote")

    assert outcome.stored is True
    assert len(source.stored) == 1


@pytest.mark.asyncio
async def test_store_both_writes_disk_and_source(tmp_path):
    """``config:store`` to both writes the file and publishes to the source."""
    manager = build_manager(tmp_path, enabled=True)
    source = FakeConfigSource()
    manager.attach_source(source)
    await manager.apply_envelope(make_envelope(ConfigSections(core={"task_timeout": 9.0})), source="remote")

    outcome = await manager.store_config("both")

    assert outcome.stored is True
    assert (tmp_path / "config.yml").exists()
    assert len(source.stored) == 1


@pytest.mark.asyncio
async def test_store_remote_without_source_is_not_configured(tmp_path):
    """A remote target without an attached source is CONFIG_SOURCE_NOT_CONFIGURED."""
    manager = build_manager(tmp_path, enabled=True)

    outcome = await manager.store_config("remote")

    assert outcome.stored is False
    assert outcome.error_code == CONFIG_SOURCE_NOT_CONFIGURED


@pytest.mark.asyncio
async def test_store_disabled_returns_disabled(tmp_path):
    """With the master switch off, a remote store is rejected with
    REMOTE_CONFIG_DISABLED rather than publishing to the source."""
    manager = build_manager(tmp_path, enabled=False)
    source = FakeConfigSource()
    manager.attach_source(source)

    outcome = await manager.store_config("remote")

    assert outcome.stored is False
    assert outcome.error_code == REMOTE_CONFIG_DISABLED
    assert source.stored == []


@pytest.mark.asyncio
async def test_store_remote_publishes_applied_patch_without_l1(tmp_path):
    """The published envelope carries the applied patch: an L1-only key is not
    republished as L3, and a services-only apply leaves ``core`` absent."""
    manager = build_manager(tmp_path, enabled=True)
    manager.register_section(
        DEMO_SECTION,
        DemoSettings,
        apply=lambda _: None,
        bootstrap=lambda: {"batch_size": 777},
    )
    manager.seed_bootstrap()
    source = FakeConfigSource()
    manager.attach_source(source)
    await manager.apply_envelope(
        make_envelope(ConfigSections(services={DEMO_SECTION: {"greeting": "howdy"}})),
        source="remote",
    )

    outcome = await manager.store_config("remote")

    assert outcome.stored is True
    envelope = decode_config_envelope(source.stored[0])
    assert envelope is not None
    published = msgspec.msgpack.decode(envelope.settings, type=ConfigSections)
    assert published.core is None
    assert published.services == {DEMO_SECTION: {"greeting": "howdy"}}


@pytest.mark.asyncio
async def test_store_remote_source_failure_is_unavailable(tmp_path):
    """A remote store failure maps to CONFIG_SOURCE_UNAVAILABLE (transient)."""
    manager = build_manager(tmp_path, enabled=True)
    source = FakeConfigSource(store_error=RuntimeError("boom"))
    manager.attach_source(source)

    outcome = await manager.store_config("remote")

    assert outcome.stored is False
    assert outcome.error_code == CONFIG_SOURCE_UNAVAILABLE


@pytest.mark.asyncio
async def test_write_local_failure_is_store_failed(tmp_path, monkeypatch):
    """A local disk write failure maps to CONFIG_STORE_FAILED (local-disk only)."""

    def boom(path, sections):
        raise OSError("disk full")

    monkeypatch.setattr(config_manager_module, "write_local_config", boom)
    manager = build_manager(tmp_path, enabled=True)
    await manager.apply_envelope(make_envelope(ConfigSections(core={"task_timeout": 9.0})), source="remote")

    outcome = await manager.store_config("disk")

    assert outcome.stored is False
    assert outcome.error_code == CONFIG_STORE_FAILED
