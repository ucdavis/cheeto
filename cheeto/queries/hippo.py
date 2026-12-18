"""HippoEvent (ingested HiPPO event record) query helpers."""

from __future__ import annotations

from datetime import datetime

from beanie.operators import In

from ..models.hippo import HippoEvent


async def find_hippo_events(
    *,
    endpoint: str,
    status: str | None = None,
    action: str | None = None,
    hippo_ids: list[int] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> list[HippoEvent]:
    """HippoEvent records of one HiPPO endpoint, oldest first.

    `endpoint` is required: `hippo_id` is only unique per endpoint, and an
    event of another endpoint (dev vs. prod) must never be acted on with this
    endpoint's client. `since`/`until` are inclusive bounds on
    `first_seen_at`. Oldest first, so that a caller which replays events
    handles a CreateAccount before a later event for the same user.
    """
    filters = [HippoEvent.hippo_endpoint == endpoint]
    if status is not None:
        filters.append(HippoEvent.status == status)
    if action is not None:
        filters.append(HippoEvent.action == action)
    if hippo_ids is not None:
        filters.append(In(HippoEvent.hippo_id, hippo_ids))
    if since is not None:
        filters.append(HippoEvent.first_seen_at >= since)
    if until is not None:
        filters.append(HippoEvent.first_seen_at <= until)
    return await (
        HippoEvent.find(*filters, fetch_links=True, nesting_depth=1)
        .sort('+first_seen_at', '+hippo_id')
        .to_list()
    )
