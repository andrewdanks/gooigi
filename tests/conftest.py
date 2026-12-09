"""Shared pytest fixtures for Temporal-Luigi tests."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest_asyncio
from temporalio.testing import WorkflowEnvironment


@pytest_asyncio.fixture(scope="session")
async def temporal_env() -> AsyncIterator[WorkflowEnvironment]:
    """Start a single local Temporal dev server shared across the test suite."""
    async with await WorkflowEnvironment.start_local() as env:
        yield env
